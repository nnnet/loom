using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace ClickHouse.Loom.Tests;

/// <summary>Against a stubbed transport: what each call sends, what it reads back, and the errors.</summary>
public class LoomClientTests
{
    private readonly Stub _stub = new();

    private LoomClient Client(string token = "") => new(
        new LoomClientOptions { BaseUrl = "http://loom.test/", Token = token, Org = "dev", Namespace = "local", Agent = "dotnet-test" },
        new HttpClient(_stub));

    [Fact]
    public async Task SetSendsTheIdentityKeyAndValueAndReadsTheVersion()
    {
        _stub.Answer(200, """{"version":1731888000000000001,"memory_id":"m-1","content_sha256":"ab","status":"active","pinned":false}""");
        var r = await Client("tok").SetAsync(
            "seat_pref",
            new Dictionary<string, string> { ["seat"] = "aisle" },
            new Dictionary<string, object?> { ["tags"] = new[] { "travel" } });

        var s = _stub.Seen.Single();
        Assert.Equal(HttpMethod.Post, s.Method);
        Assert.Equal("http://loom.test/v1/memory.set", s.Url);
        Assert.Equal("Bearer tok", s.Header("Authorization"));
        Assert.Equal("application/json", s.ContentType);
        Assert.Equal("application/json", s.Header("Accept"));
        Assert.Equal("loom-dotnet/0.1.0", s.Header("User-Agent"));
        Assert.Matches("^[0-9a-f-]{36}$", s.Header("X-Request-Id"));
        Assert.Equal("dev", s.Body.GetProperty("org").GetString());
        Assert.Equal("local", s.Body.GetProperty("namespace").GetString());
        Assert.Equal("dotnet-test", s.Body.GetProperty("agent").GetString());
        Assert.Equal("seat_pref", s.Body.GetProperty("memory_key").GetString());
        Assert.Equal("aisle", s.Body.GetProperty("value").GetProperty("seat").GetString());
        Assert.Equal("travel", s.Body.GetProperty("tags")[0].GetString());

        Assert.Equal(1731888000000000001L, r.Version); // above 2^53, exact as a long
        Assert.Equal("m-1", r.MemoryId);
        Assert.Equal("active", r.Status);
    }

    [Fact]
    public async Task NoTokenSendsNoAuthorizationHeader()
    {
        _stub.Answer(200, """{"found":false}""");
        await Client().GetAsync("k");
        Assert.Null(_stub.Seen.Single().Header("Authorization"));
    }

    [Fact]
    public async Task GetReadsTheValueAsWrittenOrNotFound()
    {
        _stub.Answer(200, """{"found":true,"memory_id":"m-2","value":{"seat":"aisle"},"memory_type":"fact","version":7}""");
        var r = await Client().GetAsync("seat_pref");
        Assert.Equal("/v1/memory.get", new Uri(_stub.Seen[0].Url).AbsolutePath);
        Assert.Equal("seat_pref", _stub.Seen[0].Body.GetProperty("memory_key").GetString());
        Assert.True(r.Found);
        Assert.Equal("aisle", r.Value!.Value.GetProperty("seat").GetString());
        Assert.Equal("fact", r.MemoryType);
        Assert.Equal(7L, r.Version);

        _stub.Answer(200, """{"found":false,"version":null}""");
        var missing = await Client().GetAsync("nothing_here");
        Assert.False(missing.Found);
        Assert.Null(missing.Value);
        Assert.Null(missing.Version);
    }

    [Fact]
    public async Task ClientRaisesWhenCoverageMissing()
    {
        // An older build serves today's row and names the field in ignored_args.
        _stub.Answer(200, """{"found":true,"value":"today's text","ignored_args":["known_as_of"]}""");
        var at = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("seat_pref", at, null));
        Assert.Equal(LoomClient.PastTimeNotAnswered, e.Code);
        Assert.Equal("dependency", e.Category);
        Assert.True(e.Retryable);
        Assert.Contains("known_as_of", e.Message);
        Assert.Equal("2030-01-01T00:00:00.000000Z", _stub.Seen[0].Body.GetProperty("known_as_of").GetString());
        Assert.False(_stub.Seen[0].Body.TryGetProperty("as_of", out _));

        _stub.Answer(200, """{"found":false,"verdict":"no_recorded_assertion","coverage":{"complete":true}}""");
        var r = await Client().GetAsync("seat_pref", null, at);
        Assert.False(r.Found);
        Assert.Equal("no_recorded_assertion", r.Raw.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task OpWithoutCoverageDoesNotRaise()
    {
        _stub.Answer(200, """{"found":true}""");
        Assert.True((await Client().GetAsync("seat_pref")).Found);
        // An op whose answer has no coverage block keeps its as_of, through the generic call.
        _stub.Answer(200, """{"results":[]}""");
        var listed = await Client().CallAsync(
            "memory.search_trace",
            new Dictionary<string, object?> { ["query"] = "q", ["as_of"] = "2030-01-01T00:00:00Z" });
        Assert.Equal(0, listed.GetProperty("results").GetArrayLength());
        Assert.Equal("/v1/memory.search_trace", new Uri(_stub.Seen[1].Url).AbsolutePath);
        Assert.Equal("dev", _stub.Seen[1].Body.GetProperty("org").GetString());
    }

    [Fact]
    public async Task SearchSendsQueryAndTopKAndReadsHitsInOrder()
    {
        _stub.Answer(200, """
            {"results":[
              {"memory_key":"a","memory_type":"fact","content_excerpt":"x","similarity":0.9,"rank_score":0.8},
              {"memory_key":"b","memory_type":"note","content_excerpt":"y","similarity":0.5,"rank_score":0.4}]}
            """);
        var r = await Client().SearchAsync("which seat?", 5);
        var s = _stub.Seen.Single();
        Assert.Equal("/v1/memory.search", new Uri(s.Url).AbsolutePath);
        Assert.Equal("which seat?", s.Body.GetProperty("query").GetString());
        Assert.Equal(5, s.Body.GetProperty("top_k").GetInt32());
        Assert.Equal(new[] { "a", "b" }, r.Hits.Select(h => h.MemoryKey));
        Assert.Equal(0.9, r.Hits[0].Similarity);
        Assert.Equal(0.4, r.Hits[1].RankScore);
    }

    [Fact]
    public async Task DeleteSendsTheKeyAndReadsTheTombstone()
    {
        _stub.Answer(200, """{"tombstoned":true,"found":true,"version":9}""");
        var r = await Client().DeleteAsync("seat_pref");
        var s = _stub.Seen.Single();
        Assert.Equal("/v1/memory.delete", new Uri(s.Url).AbsolutePath);
        Assert.Equal("seat_pref", s.Body.GetProperty("memory_key").GetString());
        Assert.True(r.Tombstoned);
        Assert.True(r.Found);
        Assert.Equal(9L, r.Version);
    }

    [Theory]
    [InlineData(422, "VALIDATION_ERROR", "input", false)]
    [InlineData(403, "NAMESPACE_NOT_ACCESSIBLE", "auth", false)]
    [InlineData(429, "RATE_LIMITED", "capacity", true)]
    [InlineData(503, "BACKEND_UNAVAILABLE", "dependency", true)]
    [InlineData(503, "SCHEMA_PENDING", "configuration", false)]
    [InlineData(500, "INTERNAL_ERROR", "internal", false)]
    public async Task AnErrorCarriesTheEnvelopesCodeCategoryAndRetryable(int status, string code, string category, bool retryable)
    {
        _stub.Answer(
            status,
            JsonSerializer.Serialize(new { detail = new { code, message = "m", category, retryable, retry_after_s = 2 } }),
            ("X-Request-Id", "req-1"));
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));
        Assert.Equal(status, e.Status);
        Assert.Equal(code, e.Code);
        Assert.Equal(category, e.Category);
        Assert.Equal(retryable, e.Retryable);
        Assert.Equal(2.0, e.RetryAfterSeconds);
        Assert.Equal("req-1", e.RequestId);
        Assert.Equal("memory.get", e.Op);
        Assert.Equal("m", e.Message);
        Assert.Equal(code, e.Detail.GetProperty("code").GetString());
    }

    [Fact]
    public async Task NotFoundIsMatchedByCode()
    {
        _stub.Answer(404, """{"detail":{"code":"NOT_FOUND","message":"no such key","category":"input","retryable":false}}""");
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().DeleteAsync("k"));
        Assert.Equal("NOT_FOUND", e.Code);
        Assert.False(e.Retryable);
    }

    [Theory]
    [InlineData(400, "input", false)]
    [InlineData(401, "auth", false)]
    [InlineData(403, "auth", false)]
    [InlineData(408, "capacity", true)]
    [InlineData(429, "capacity", true)]
    [InlineData(502, "dependency", true)]
    [InlineData(503, "dependency", true)]
    [InlineData(504, "dependency", true)]
    [InlineData(500, "internal", false)]
    public async Task ABodyWithoutAnEnvelopeIsClassedByStatus(int status, string category, bool retryable)
    {
        _stub.Answer(status, "<html>proxy error</html>", ("Retry-After", "30"));
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().SetAsync("k", "v"));
        Assert.Equal("", e.Code);
        Assert.Equal(category, e.Category);
        Assert.Equal(retryable, e.Retryable);
        Assert.Equal(30.0, e.RetryAfterSeconds);
        Assert.Equal("<html>proxy error</html>", e.Message);
        Assert.Equal(_stub.Seen[0].Header("X-Request-Id"), e.RequestId);
    }

    [Fact]
    public async Task ATextDetailIsTheMessage()
    {
        _stub.Answer(401, """{"detail":"Not authenticated"}""");
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));
        Assert.Equal("Not authenticated", e.Message);
        Assert.Equal("auth", e.Category);
    }

    [Fact]
    public async Task ASuccessThatIsNotAJsonObjectIsABadResponse()
    {
        _stub.Answer(200, "[]");
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));
        Assert.Equal("BAD_RESPONSE", e.Code);
        Assert.Equal("internal", e.Category);
    }

    private LoomClient ClientWith(ISessionProtectionStore? store) => new(Protection.Options(store), new HttpClient(_stub));

    // `levels` arrays, each the only item of the one above; the deepest holds `innermost`.
    private static string Arrays(int levels, string innermost = "") =>
        new string('[', levels) + innermost + new string(']', levels);

    // `levels` objects, each a value of the one above, which opens with `open`; the deepest is `innermost`.
    private static string Objects(int levels, string open = """{"a":""", string innermost = "{}") =>
        string.Concat(Enumerable.Repeat(open, levels - 1)) + innermost + new string('}', levels - 1);

    // A memory.get answer whose arrays and objects nest `levels` deep: the answer object, then the value's arrays.
    private static string AnswerOfArrays(int levels) => """{"found":true,"value":""" + Arrays(levels - 1) + "}";

    // 65 is one level more than System.Text.Json reads by default; 512 is the client's bound.
    public static TheoryData<int, bool> DepthsWithAndWithoutAStore()
    {
        var rows = new TheoryData<int, bool>();
        foreach (var levels in new[] { 65, 100, 110, 116, 254, 512 })
        {
            rows.Add(levels, false);
            rows.Add(levels, true);
        }
        return rows;
    }

    [Theory]
    [MemberData(nameof(DepthsWithAndWithoutAStore))]
    public async Task AnAnswerNestedUpToTheBoundIsReadWithOrWithoutAStore(int levels, bool withStore)
    {
        var store = withStore ? new RecordingStore() : null;
        _stub.Answer(200, AnswerOfArrays(levels));
        var r = await ClientWith(store).GetAsync("k");

        Assert.True(r.Found);
        Assert.Equal(Arrays(levels - 1), r.Value!.Value.GetRawText());
        if (store is not null)
        {
            Assert.Equal(0, store.Reads);
            Assert.Equal(0, store.Marks);
        }
    }

    [Fact]
    public async Task AnAnswerOfObjectsNestedToTheBoundIsRead()
    {
        var body = Objects(512);
        _stub.Answer(200, body);
        var answer = await Client().CallAsync("memory.list");
        Assert.Equal(body, answer.GetRawText());
    }

    [Fact]
    public async Task EveryCallReadsAnAnswerNestedToTheBound()
    {
        var deep = Arrays(511);
        _stub.Answer(
            200,
            """{"found":true,"tombstoned":true,"version":7,"memory_id":"m-1","results":[],"coverage":{},"deep":""" + deep + "}");
        var client = Client();

        var set = await client.SetAsync("k", "v");
        Assert.Equal("m-1", set.MemoryId);
        var got = await client.GetAsync("k");
        Assert.True(got.Found);
        var past = await client.GetAsync("k", new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero), null);
        Assert.Equal(7L, past.Version);
        var searched = await client.SearchAsync("q", 5);
        Assert.Empty(searched.Hits);
        var deleted = await client.DeleteAsync("k");
        Assert.True(deleted.Tombstoned);
        var called = await client.CallAsync("memory.list");
        Assert.Equal(7L, called.GetProperty("version").GetInt64());

        Assert.All(
            new[] { set.Raw, got.Raw, past.Raw, searched.Raw, deleted.Raw, called },
            raw => Assert.Equal(deep, raw.GetProperty("deep").GetRawText()));
        Assert.Equal(6, _stub.Seen.Count);
    }

    [Fact]
    public async Task AnErrorNestedUpToTheBoundKeepsItsCode()
    {
        var at = Arrays(510);
        _stub.Answer(422, """{"detail":{"code":"VALIDATION_FAILED","message":"m","category":"input","at":""" + at + "}}");
        var e = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));

        Assert.Equal("VALIDATION_FAILED", e.Code);
        Assert.Equal("m", e.Message);
        Assert.Equal(at, e.Detail.GetProperty("at").GetRawText());
    }

    [Theory]
    [InlineData("arrays")]
    [InlineData("objects")]
    public async Task AnAnswerNestedPastTheBoundIsWhatItWas(string shape)
    {
        var body = shape == "arrays" ? AnswerOfArrays(513) : Objects(513);

        _stub.Answer(200, body);
        var refused = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));
        Assert.Equal("BAD_RESPONSE", refused.Code);
        Assert.Equal("internal", refused.Category);
        Assert.False(refused.Retryable);

        _stub.Answer(422, body);
        var failed = await Assert.ThrowsAsync<LoomException>(() => Client().GetAsync("k"));
        Assert.Equal("", failed.Code);
        Assert.Equal("input", failed.Category);
        Assert.Equal(body[..200], failed.Message);

        foreach (var status in new[] { 200, 422 })
        {
            var store = new RecordingStore();
            _stub.Answer(status, body);
            await Assert.ThrowsAsync<SessionProtectionUnavailableException>(() => ClientWith(store).GetAsync("k"));
            Assert.Equal(SessionProtectionState.Protected, store.State);
        }
    }

    // A read that needed stack in proportion to the answer's depth would end the test process here.
    [Fact]
    public async Task TheDeepestAnswerIsReadOnASmallStack()
    {
        const string shallow = """{"found":true,"value":[]}""";
        (string Shape, string Body)[] answers =
        [
            // The control: a read that fails here says the stack is too small for a call of any depth.
            ("shallow", shallow),
            ("arrays", AnswerOfArrays(512)),
            ("objects", Objects(512)),
            // Each object holds a scalar before the object below it.
            ("objects under a second key", Objects(512, """{"a":0,"b":""")),
        ];
        var store = new RecordingStore();
        (string Name, LoomClient Client)[] clients = [("no store", ClientWith(null)), ("store", ClientWith(store))];

        // Each client's first calls are made here: loading and compiling the path takes stack once.
        _stub.Answer(200, shallow);
        foreach (var (_, client) in clients)
        {
            Assert.True((await client.GetAsync("k")).Found);
            Assert.True((await client.CallAsync("memory.list")).GetProperty("found").GetBoolean());
        }

        var outcomes = new List<string>();
        var thread = new Thread(
            () =>
            {
                // An exception that left this thread would end the process as a stack overflow does,
                // so every outcome is kept and asserted after the join.
                foreach (var (shape, body) in answers)
                {
                    _stub.Answer(200, body);
                    foreach (var (name, client) in clients)
                    {
                        outcomes.Add($"{name}, GetAsync, {shape}: " + Outcome(() => client.GetAsync("k"), r => r.Raw, body));
                        outcomes.Add($"{name}, CallAsync, {shape}: " + Outcome(() => client.CallAsync("memory.list"), r => r, body));
                    }
                }
            },
            256 * 1024);
        thread.Start();
        thread.Join();

        var unread = outcomes.Where(row => !row.EndsWith(": read", StringComparison.Ordinal)).ToList();
        if (unread.Count > 0)
        {
            Assert.Fail(string.Join("\n", unread));
        }
        Assert.Equal(answers.Length * clients.Length * 2, outcomes.Count);
        Assert.Equal(0, store.Marks);
    }

    // One call made on the calling thread, as a word: "read" when its task was complete when the
    // call returned and the answer is `body`. Nothing is thrown.
    private static string Outcome<T>(Func<Task<T>> call, Func<T, JsonElement> raw, string body)
    {
        try
        {
            var task = call();
            if (!task.IsCompleted)
            {
                return "not complete when the call returned";
            }
            return raw(task.GetAwaiter().GetResult()).GetRawText() == body ? "read" : "another answer";
        }
        catch (Exception e)
        {
            return e is LoomException failed ? $"{e.GetType().Name} {failed.Code}" : e.GetType().Name;
        }
    }

    // A type of the caller's: each holds the next in its one property.
    private sealed record Link
    {
        public Link? Next { get; init; }
    }

    // The kinds of value a caller hands the client. The deepest array or object of each is empty, or holds a null property.
    private static readonly string[] Shapes = ["element", "node", "list", "dictionary", "record"];

    // The kinds whose deepest array or object holds the number 1.
    private static readonly string[] ScalarShapes =
        ["list of 1", "dictionary of 1", "element of arrays of 1", "element of objects of 1"];

    private static JsonElement Element(string text)
    {
        using var doc = JsonDocument.Parse(text, new JsonDocumentOptions { MaxDepth = 1_000 });
        return doc.RootElement.Clone();
    }

    // A value of one shape whose arrays and objects nest `levels` deep, and the JSON it is sent as.
    private static (object Value, string Text) Nested(string shape, int levels)
    {
        switch (shape)
        {
            case "element":
                return (Element(Arrays(levels)), Arrays(levels));
            case "node":
                JsonNode node = new JsonArray();
                for (var i = 1; i < levels; i++)
                {
                    node = new JsonArray(node);
                }
                return (node, Arrays(levels));
            case "list":
            case "list of 1":
                var list = shape == "list" ? new List<object?>() : new List<object?> { 1 };
                for (var i = 1; i < levels; i++)
                {
                    list = [list];
                }
                return (list, Arrays(levels, shape == "list" ? "" : "1"));
            case "dictionary":
            case "dictionary of 1":
                var dictionary = shape == "dictionary" ? new Dictionary<string, object?>() : new Dictionary<string, object?> { ["a"] = 1 };
                for (var i = 1; i < levels; i++)
                {
                    dictionary = new Dictionary<string, object?> { ["a"] = dictionary };
                }
                return (dictionary, Objects(levels, innermost: shape == "dictionary" ? "{}" : """{"a":1}"""));
            case "record":
                var link = new Link();
                for (var i = 1; i < levels; i++)
                {
                    link = new Link { Next = link };
                }
                return (link, Objects(levels, """{"Next":""", """{"Next":null}"""));
            case "element of arrays of 1":
                return (Element(Arrays(levels, "1")), Arrays(levels, "1"));
            case "element of objects of 1":
                var objects = Objects(levels, innermost: """{"a":1}""");
                return (Element(objects), objects);
            default:
                throw new ArgumentOutOfRangeException(nameof(shape), shape, "not a shape");
        }
    }

    private static TheoryData<string, int> Rows(string[] shapes, params int[] depths)
    {
        var rows = new TheoryData<string, int>();
        foreach (var levels in depths)
        {
            foreach (var shape in shapes)
            {
                rows.Add(shape, levels);
            }
        }
        return rows;
    }

    // 65 is one level more than System.Text.Json serializes by default and 256 is the client's bound;
    // 100, 101 and 253 lie between the two.
    public static TheoryData<string, int> ValuesNestedUpToTheBound() => Rows(Shapes, 65, 100, 101, 253, 256);

    [Theory]
    [MemberData(nameof(ValuesNestedUpToTheBound))]
    public async Task AValueNestedUpToTheBoundIsSent(string shape, int levels)
    {
        var (value, text) = Nested(shape, levels);
        await Client().SetAsync("k", value);

        Assert.Equal(text, _stub.Seen.Single().Body.GetProperty("value").GetRawText());
    }

    // The serializer counts a scalar inside a list or a dictionary as one level more, and one inside a
    // JsonElement as none: the client's bound counts arrays and objects alone, whatever the kind of value.
    public static TheoryData<string, int> ScalarsInsideTheDeepestArrayOrObject() => Rows(ScalarShapes, 64, 65, 256);

    [Theory]
    [MemberData(nameof(ScalarsInsideTheDeepestArrayOrObject))]
    public async Task AValueWhoseDeepestArrayOrObjectHoldsAScalarIsSentToTheBound(string shape, int levels)
    {
        var (value, text) = Nested(shape, levels);
        await Client().SetAsync("k", value);

        Assert.Equal(text, _stub.Seen.Single().Body.GetProperty("value").GetRawText());
    }

    [Fact]
    public async Task EveryCallSendsAnInputFieldNestedToTheBound()
    {
        var (deep, text) = Nested("dictionary of 1", 256);
        var fields = new Dictionary<string, object?> { ["metadata"] = deep };
        _stub.Answer(200, """{"found":true,"results":[]}""");
        var client = Client();
        var store = new RecordingStore();

        await client.SetAsync("k", "v", fields);
        await client.GetAsync("k", fields);
        await client.SearchAsync("q", 5, fields);
        await client.DeleteAsync("k", fields);
        await client.CallAsync("memory.list", fields);
        await client.WithRun("run-1").CallAsync("memory.list", fields);
        await ClientWith(store).WithAutomaticCapture().SetAsync("k", "v", fields);

        Assert.Equal(7, _stub.Seen.Count);
        Assert.All(_stub.Seen, s => Assert.Equal(text, s.Body.GetProperty("metadata").GetRawText()));
        Assert.Equal("run-1", _stub.Seen[5].Header(RunHeader));
        Assert.Equal(0, store.Marks);
    }

    [Fact]
    public async Task AValueTheClientReadIsSentBack()
    {
        var value = Arrays(253);
        _stub.Answer(200, """{"found":true,"value":""" + value + "}");
        var client = Client();

        var read = await client.GetAsync("k");
        await client.SetAsync("k", read.Value!.Value);

        Assert.Equal(value, _stub.Seen[1].Body.GetProperty("value").GetRawText());
    }

    public static TheoryData<string> ArgumentsPastTheBound()
    {
        var rows = new TheoryData<string>();
        foreach (var shape in Shapes.Concat(ScalarShapes).Append("list that holds itself"))
        {
            rows.Add(shape);
        }
        return rows;
    }

    [Theory]
    [MemberData(nameof(ArgumentsPastTheBound))]
    public async Task AnArgumentPastTheBoundIsRefusedAndNothingIsSent(string shape)
    {
        object value;
        if (shape == "list that holds itself")
        {
            var loop = new List<object?>();
            loop.Add(loop);
            value = loop;
        }
        else
        {
            value = Nested(shape, 257).Value;
        }
        var fields = new Dictionary<string, object?> { ["metadata"] = value };
        var clean = new RecordingStore();
        var marked = new RecordingStore(SessionProtectionState.Protected);
        LoomClient[] clients =
        [
            Client(),
            ClientWith(clean),
            ClientWith(clean).WithAutomaticCapture(),
            ClientWith(marked).WithAutomaticCapture(),
        ];

        foreach (var client in clients)
        {
            Refused("value", await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync("k", value)));
            Refused("metadata", await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync("k", "v", fields)));
            Refused("metadata", await Assert.ThrowsAsync<ArgumentException>(() => client.GetAsync("k", fields)));
            Refused("metadata", await Assert.ThrowsAsync<ArgumentException>(() => client.SearchAsync("q", 5, fields)));
            Refused("metadata", await Assert.ThrowsAsync<ArgumentException>(() => client.DeleteAsync("k", fields)));
            // CallAsync is not async: it throws from the call, as its null check does.
            Refused("metadata", Assert.Throws<ArgumentException>(() => { _ = client.CallAsync("memory.list", fields); }));
        }

        Assert.Empty(_stub.Seen);
        Assert.All(new[] { clean, marked }, store => Assert.Equal((0, 0), (store.Reads, store.Marks)));
    }

    // The refusal names the field and the bound, and quotes neither the value nor the serializer's path through it.
    private static void Refused(string field, ArgumentException e)
    {
        Assert.Equal(field, e.ParamName);
        Assert.Contains("256", e.Message);
        Assert.DoesNotContain("$", e.Message);
        Assert.DoesNotContain("Next", e.Message);
        Assert.IsAssignableFrom<JsonException>(e.InnerException);
    }

    // A send that needed more stack than a small thread has would end the test process here.
    [Fact]
    public async Task TheDeepestArgumentIsSentOnASmallStack()
    {
        const string answer = """{"version":1}""";
        // The control: a send that fails here says the stack is too small for a call of any depth.
        var values = new List<(string Shape, object Value, string Text)> { ("shallow", "v", "\"v\"") };
        foreach (var shape in Shapes)
        {
            var (value, text) = Nested(shape, 256);
            values.Add((shape, value, text));
        }
        var store = new RecordingStore();
        (string Name, LoomClient Client)[] clients = [("no store", ClientWith(null)), ("store", ClientWith(store))];

        // Each client's first calls are made here: loading and compiling the path takes stack once.
        _stub.Answer(200, answer);
        foreach (var (_, client) in clients)
        {
            Assert.Equal(1L, (await client.SetAsync("k", "v")).Version);
            Assert.Equal(1L, (await client.CallAsync("memory.set", new Dictionary<string, object?> { ["value"] = "v" })).GetProperty("version").GetInt64());
        }
        var before = _stub.Seen.Count;

        var outcomes = new List<string>();
        var thread = new Thread(
            () =>
            {
                // An exception that left this thread would end the process as a stack overflow does,
                // so every outcome is kept and asserted after the join.
                foreach (var (shape, value, _) in values)
                {
                    var input = new Dictionary<string, object?> { ["value"] = value };
                    foreach (var (name, client) in clients)
                    {
                        outcomes.Add($"{name}, SetAsync, {shape}: " + Outcome(() => client.SetAsync("k", value), r => r.Raw, answer));
                        outcomes.Add($"{name}, CallAsync, {shape}: " + Outcome(() => client.CallAsync("memory.set", input), r => r, answer));
                    }
                }
            },
            256 * 1024);
        thread.Start();
        thread.Join();

        var unsent = outcomes.Where(row => !row.EndsWith(": read", StringComparison.Ordinal)).ToList();
        if (unsent.Count > 0)
        {
            Assert.Fail(string.Join("\n", unsent));
        }
        Assert.Equal(values.Count * clients.Length * 2, outcomes.Count);
        // Each value four times: both clients, both calls.
        Assert.Equal(
            values.SelectMany(v => Enumerable.Repeat(v.Text, clients.Length * 2)),
            _stub.Seen.Skip(before).Select(s => s.Body.GetProperty("value").GetRawText()));
        Assert.Equal(0, store.Marks);
    }

    [Fact(Timeout = 10_000)]
    public async Task ATimeoutIsARetryableDependencyError()
    {
        _stub.Hang = true;
        // HttpClient's own 100 s timeout off, so only the client's Timeout can end the call.
        using var client = new LoomClient(
            new LoomClientOptions { BaseUrl = "http://loom.test", Token = "", Org = "dev", Namespace = "local", Agent = "a", Timeout = TimeSpan.FromMilliseconds(200) },
            new HttpClient(_stub) { Timeout = Timeout.InfiniteTimeSpan });
        var e = await Assert.ThrowsAsync<LoomException>(() => client.GetAsync("k"));
        Assert.Equal("TIMEOUT", e.Code);
        Assert.Equal(0, e.Status);
        Assert.Equal("dependency", e.Category);
        Assert.True(e.Retryable);
    }

    [Fact]
    public async Task CancellingTheCallIsNotALoomError()
    {
        _stub.Hang = true;
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Client().GetAsync("k", cancellationToken: cancel.Token));
    }

    [Fact]
    public async Task AnUnreachableServerIsARetryableDependencyError()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        using var client = new LoomClient(
            new LoomClientOptions { BaseUrl = $"http://127.0.0.1:{port}", Token = "", Org = "dev", Namespace = "local", Agent = "a" });
        var e = await Assert.ThrowsAsync<LoomException>(() => client.GetAsync("k"));
        Assert.Equal("UNREACHABLE", e.Code);
        Assert.Equal(0, e.Status);
        Assert.Equal("dependency", e.Category);
        Assert.True(e.Retryable);
    }

    [Fact]
    public async Task TheClientsOwnHttpClientDoesNotFollowARedirect()
    {
        using var elsewhere = new RawServer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        using var loom = new RawServer(
            $"HTTP/1.1 307 Temporary Redirect\r\nLocation: {elsewhere.Url}/v1/memory.set\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        using var client = new LoomClient(
            new LoomClientOptions { BaseUrl = loom.Url, Token = "tok", Org = "dev", Namespace = "local", Agent = "a" });
        var e = await Assert.ThrowsAsync<LoomException>(() => client.SetAsync("k", "private value"));
        Assert.Equal(307, e.Status);
        Assert.Single(loom.Requests);
        Assert.Empty(elsewhere.Requests);
    }

    [Fact]
    public void TheIdentityAndBaseUrlAreRequired()
    {
        Assert.Throws<ArgumentException>(() => new LoomClient(
            new LoomClientOptions { BaseUrl = "", Org = "o", Namespace = "n", Agent = "a" }));
        Assert.Throws<ArgumentException>(() => new LoomClient(
            new LoomClientOptions { BaseUrl = "http://loom.test", Org = "o", Namespace = "n", Agent = " " }));
    }

    private const string RunHeader = "X-Loom-Run-Id";

    [Theory]
    [InlineData(" run-1 ", "run-1")]
    [InlineData("\trun-1\r\n", "run-1")]
    [InlineData("run 1 ~ {a=b}", "run 1 ~ {a=b}")]
    public async Task WithRun_SendsTheRunHeader(string id, string label)
    {
        _stub.Answer(200, """{"results":[]}""");
        await Client().WithRun(id).SearchAsync("which seat?", 5);

        var s = _stub.Seen.Single();
        Assert.Equal(label, s.Header(RunHeader));
        // The label is a header only: a body run_id would filter the search.
        Assert.False(s.Body.TryGetProperty("run_id", out _));
        Assert.Equal("which seat?", s.Body.GetProperty("query").GetString());
    }

    [Fact]
    public async Task WithRun_LeavesTheParentUnlabelled()
    {
        _stub.Answer(200, """{"found":false}""");
        var parent = Client("tok");
        var bound = parent.WithRun("run-1");

        await bound.GetAsync("k");
        Assert.Equal("run-1", _stub.Seen[^1].Header(RunHeader));
        // The bound client keeps the parent's server, token and identity.
        Assert.Equal("http://loom.test/v1/memory.get", _stub.Seen[^1].Url);
        Assert.Equal("Bearer tok", _stub.Seen[^1].Header("Authorization"));
        Assert.Equal("dotnet-test", _stub.Seen[^1].Body.GetProperty("agent").GetString());

        await parent.GetAsync("k");
        Assert.Null(_stub.Seen[^1].Header(RunHeader));
        Assert.Equal(2, _stub.Seen.Count);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("rün")]
    [InlineData("a\nb")]
    [InlineData("a\tb")]
    [InlineData("a\u007fb")]
    [InlineData(null)]
    public async Task AnUnsendableRunId_SendsNoHeader(string? id)
    {
        _stub.Answer(200, """{"found":false}""");
        // From a labelled client: the id given replaces its label.
        var r = await Client().WithRun("run-1").WithRun(id).GetAsync("k");

        Assert.False(r.Found);
        Assert.Null(_stub.Seen.Single().Header(RunHeader));
    }

    [Fact]
    public async Task DisposingTheBoundClient_LeavesTheParentUsable()
    {
        using var server = new RawServer("HTTP/1.1 200 OK\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"found\":false}");
        // No HttpClient passed in: the parent makes and owns the one both clients send through.
        using var parent = new LoomClient(
            new LoomClientOptions { BaseUrl = server.Url, Token = "", Org = "dev", Namespace = "local", Agent = "dotnet-test" });

        using (var bound = parent.WithRun("run-1"))
        {
            Assert.False((await bound.GetAsync("k")).Found);
        }
        Assert.False((await parent.GetAsync("k")).Found);

        Assert.Equal(2, server.Requests.Count);
        Assert.Contains("\r\nX-Loom-Run-Id: run-1\r\n", server.Requests[0]);
        Assert.DoesNotContain("X-Loom-Run-Id", server.Requests[1]);
    }
}

/// <summary>Reads LOOM_BASE_URL and LOOM_API_KEY, so it runs alone: environment variables are process-wide.</summary>
[CollectionDefinition(nameof(Environment), DisableParallelization = true)]
public class EnvironmentCollection;

[Collection(nameof(Environment))]
public class FromEnvironmentTests
{
    [Fact]
    public async Task FromEnvironmentReadsTheServerAndTokenOverHttp11()
    {
        using var server = new RawServer("HTTP/1.1 200 OK\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"found\":false}");
        Environment.SetEnvironmentVariable("LOOM_BASE_URL", server.Url);
        Environment.SetEnvironmentVariable("LOOM_API_KEY", "env-token");
        try
        {
            using var client = LoomClient.FromEnvironment("dev", "local", "a");
            Assert.False((await client.GetAsync("k")).Found);
        }
        finally
        {
            Environment.SetEnvironmentVariable("LOOM_BASE_URL", null);
            Environment.SetEnvironmentVariable("LOOM_API_KEY", null);
        }
        var request = server.Requests.Single();
        Assert.StartsWith("POST /v1/memory.get HTTP/1.1\r\n", request);
        Assert.Contains("\r\nAuthorization: Bearer env-token\r\n", request);
    }
}

/// <summary>A transport that records each request and answers with a canned response.</summary>
internal sealed class Stub : HttpMessageHandler
{
    private int _status = 200;
    private string _answer = "{}";
    private (string Name, string Value)[] _headers = [];

    public List<Seen> Seen { get; } = [];

    public bool Hang { get; set; }

    public void Answer(int status, string body, params (string Name, string Value)[] headers) =>
        (_status, _answer, _headers) = (status, body, headers);

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var body = await request.Content!.ReadAsStringAsync(cancellationToken);
        Seen.Add(new Seen(
            request.Method,
            request.RequestUri!.ToString(),
            request.Headers.ToDictionary(h => h.Key, h => string.Join(", ", h.Value), StringComparer.OrdinalIgnoreCase),
            request.Content.Headers.ContentType?.MediaType,
            // A request's arrays and objects nest deeper than the parser reads by default.
            JsonDocument.Parse(body, new JsonDocumentOptions { MaxDepth = 1_000 }).RootElement.Clone()));
        if (Hang)
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
        var response = new HttpResponseMessage((HttpStatusCode)_status) { Content = new StringContent(_answer, Encoding.UTF8) };
        foreach (var (name, value) in _headers)
        {
            response.Headers.TryAddWithoutValidation(name, value);
        }
        return response;
    }
}

internal sealed record Seen(HttpMethod Method, string Url, Dictionary<string, string> Headers, string? ContentType, JsonElement Body)
{
    public string? Header(string name) => Headers.GetValueOrDefault(name);
}

/// <summary>A local socket that records each raw HTTP request and sends one canned answer.</summary>
internal sealed class RawServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly byte[] _answer;
    private readonly List<string> _requests = [];

    public RawServer(string answer)
    {
        _answer = Encoding.ASCII.GetBytes(answer);
        _listener.Start();
        _ = ServeAsync();
    }

    public string Url => $"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

    public IReadOnlyList<string> Requests
    {
        get
        {
            lock (_requests)
            {
                return [.. _requests];
            }
        }
    }

    public void Dispose() => _listener.Stop();

    private async Task ServeAsync()
    {
        while (true)
        {
            TcpClient connection;
            try
            {
                connection = await _listener.AcceptTcpClientAsync();
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                return;
            }
            using (connection)
            {
                var stream = connection.GetStream();
                var request = await ReadRequestAsync(stream);
                lock (_requests)
                {
                    _requests.Add(request);
                }
                await stream.WriteAsync(_answer);
            }
        }
    }

    private static async Task<string> ReadRequestAsync(NetworkStream stream)
    {
        var received = new List<byte>();
        var buffer = new byte[4096];
        int headEnd;
        while ((headEnd = IndexOf(received, "\r\n\r\n"u8)) < 0)
        {
            var n = await stream.ReadAsync(buffer);
            if (n == 0)
            {
                break;
            }
            received.AddRange(buffer.AsSpan(0, n).ToArray());
        }
        var head = Encoding.ASCII.GetString(received.ToArray(), 0, Math.Max(headEnd, 0));
        var lengthLine = head.Split("\r\n").FirstOrDefault(l => l.StartsWith("Content-Length:", StringComparison.OrdinalIgnoreCase));
        var length = lengthLine is null ? 0 : int.Parse(lengthLine["Content-Length:".Length..].Trim());
        while (headEnd >= 0 && received.Count < headEnd + 4 + length)
        {
            var n = await stream.ReadAsync(buffer);
            if (n == 0)
            {
                break;
            }
            received.AddRange(buffer.AsSpan(0, n).ToArray());
        }
        return Encoding.UTF8.GetString(received.ToArray());
    }

    private static int IndexOf(List<byte> haystack, ReadOnlySpan<byte> needle) =>
        haystack.ToArray().AsSpan().IndexOf(needle);
}
