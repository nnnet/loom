using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace ClickHouse.Loom.Tests;

/// <summary>
/// Each vector is the body of one answer, sent through the transport to a client with a store: the
/// outcome is what the caller and the store see.
/// </summary>
public class SessionProtectionVectorTests
{
    // Inputs on which JSON decoders differ and that the shared file does not hold, in its form.
    private const string EdgeInputs = """
        {
          "description": "Edge inputs the shared file does not hold, in its form.",
          "vectors": [
            {"name": "body-repeated-mark-last-false", "body": ["{\"mirrored\":true,\"mirrored\":false}"], "expect": "clean"},
            {"name": "body-repeated-mark-last-true", "body": ["{\"mirrored\":false,\"mirrored\":true}"], "expect": "mirrored"},
            {"name": "body-repeated-key-first-value-nested-513", "body": ["{\"a\":", {"unit": "[", "count": 512}, {"unit": "]", "count": 512}, ",\"a\":0}"], "expect": "refused"},
            {"name": "body-escaped-mark-key-last-true", "body": ["{\"mirrored\":false,\"\\u006dirrored\":true}"], "expect": "mirrored"},
            {"name": "body-escaped-mark-key-last-false", "body": ["{\"\\u006dirrored\":true,\"mirrored\":false}"], "expect": "clean"},
            {"name": "body-escaped-result-key-marked", "body": ["{\"\\u0072esult\":{\"mirrored\":true}}"], "expect": "mirrored"},
            {"name": "body-text-escaped-mark-key", "body": ["{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"\\\\u006dirrored\\\":true}\"}]}"], "expect": "mirrored"}
          ]
        }
        """;

    [Fact]
    public async Task EachVectorGivesItsOutcome() =>
        await RunAsync(await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "session_protection_vectors.json")));

    [Fact]
    public async Task EachEdgeInputGivesItsOutcome() => await RunAsync(EdgeInputs);

    [Theory]
    // A key the reader does not know, on a row and inside a fill.
    [InlineData("""{"vectors":[{"name":"a","envelope":{},"expect":"clean","note":"x"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","envelope":{"items":[]},"fill":[{"key":"items","count":1,"value":{},"unit":"x"}],"expect":"clean"}]}""")]
    // Both of envelope and body, neither, and fill beside body.
    [InlineData("""{"vectors":[{"name":"a","envelope":{},"body":["{}"],"expect":"clean"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","expect":"clean"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","body":["{}"],"fill":[],"expect":"clean"}]}""")]
    // A part that is not a string, a byte or a repeated unit.
    [InlineData("""{"vectors":[{"name":"a","body":[true],"expect":"clean"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","body":[256],"expect":"clean"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","body":[{"unit":"x"}],"expect":"clean"}]}""")]
    // An outcome outside the three, a name used twice, and no vector.
    [InlineData("""{"vectors":[{"name":"a","envelope":{},"expect":"marked"}]}""")]
    [InlineData("""{"vectors":[{"name":"a","envelope":{},"expect":"clean"},{"name":"a","envelope":{},"expect":"clean"}]}""")]
    [InlineData("""{"description":"d","vectors":[]}""")]
    public void TheReaderRefusesAFormItDoesNotKnow(string document) =>
        Assert.Throws<FormatException>(() => Vectors.Read(document));

    // Runs every row and fails with the name of each whose outcome differs.
    private static async Task RunAsync(string document)
    {
        var differ = new List<string>();
        foreach (var vector in Vectors.Read(document))
        {
            var outcome = await OutcomeAsync(vector);
            if (outcome != vector.Expect)
            {
                differ.Add($"{vector.Name}: {outcome}, want {vector.Expect}");
            }
        }
        Assert.True(differ.Count == 0, string.Join("\n", differ));
    }

    private static async Task<string> OutcomeAsync(Vector vector)
    {
        var store = new RecordingStore();
        using var client = new LoomClient(Protection.Options(store), new HttpClient(new Bytes(vector.Body)));
        try
        {
            await client.CallAsync("help.get");
        }
        catch (SessionProtectionUnavailableException)
        {
            return store.State == SessionProtectionState.Protected ? "refused" : "withheld without a mark";
        }
        catch (LoomException e)
        {
            return $"LoomException {e.Code}";
        }
        if (store.Reads == 0 && store.Marks == 0)
        {
            return "clean";
        }
        return store is { State: SessionProtectionState.Protected, Marks: 1 } ? "mirrored" : "returned without one confirmed mark";
    }
}

/// <summary>One row of a vector document: the bytes of an answer and the outcome it has.</summary>
internal sealed record Vector(string Name, string Expect, byte[] Body);

/// <summary>Reads a vector document; a form it does not know is a <see cref="FormatException"/>.</summary>
internal static class Vectors
{
    private static readonly string[] Outcomes = ["mirrored", "clean", "refused"];

    public static IReadOnlyList<Vector> Read(string document)
    {
        var root = Fields(JsonNode.Parse(document), "the document", "description", "vectors");
        if (root["vectors"] is not JsonArray rows || rows.Count == 0)
        {
            throw new FormatException("the document holds no vector");
        }
        var names = new HashSet<string>(StringComparer.Ordinal);
        var vectors = new List<Vector>();
        foreach (var node in rows)
        {
            var row = Fields(node, "a vector", "name", "expect", "envelope", "fill", "body");
            var name = Text(row["name"], "a vector's name");
            if (!names.Add(name))
            {
                throw new FormatException($"{name}: the name is used twice");
            }
            var expect = Text(row["expect"], $"{name}: expect");
            if (!Outcomes.Contains(expect))
            {
                throw new FormatException($"{name}: {expect} is not an outcome");
            }
            if (row.ContainsKey("envelope") == row.ContainsKey("body"))
            {
                throw new FormatException($"{name}: a vector holds exactly one of envelope and body");
            }
            if (row.ContainsKey("body") && row.ContainsKey("fill"))
            {
                throw new FormatException($"{name}: fill applies to an envelope, not to a body");
            }
            vectors.Add(new Vector(name, expect, row.ContainsKey("body") ? Join(row["body"], name) : Envelope(row, name)));
        }
        return vectors;
    }

    // The envelope with each fill applied in order, as UTF-8 JSON. A filled array holds separate copies of its value.
    private static byte[] Envelope(JsonObject row, string name)
    {
        if (row["envelope"]?.DeepClone() is not JsonObject envelope)
        {
            throw new FormatException($"{name}: envelope is not an object");
        }
        if (row.ContainsKey("fill"))
        {
            if (row["fill"] is not JsonArray fills)
            {
                throw new FormatException($"{name}: fill is not a list");
            }
            foreach (var entry in fills)
            {
                var fill = Fields(entry, $"{name}: a fill", "key", "count", "value", "text_repeat");
                var key = Text(fill["key"], $"{name}: a fill's key");
                if (!envelope.ContainsKey(key))
                {
                    throw new FormatException($"{name}: fill names {key}, which the envelope lacks");
                }
                if (fill["value"]?.DeepClone() is not JsonObject value)
                {
                    throw new FormatException($"{name}: a fill's value is not an object");
                }
                if (fill.ContainsKey("text_repeat"))
                {
                    var repeat = Fields(fill["text_repeat"], $"{name}: text_repeat", "unit", "count");
                    var unit = Text(repeat["unit"], $"{name}: text_repeat's unit");
                    var times = Count(repeat["count"], $"{name}: text_repeat's count");
                    value["text"] = new StringBuilder(unit.Length * times).Insert(0, unit, times).ToString();
                }
                var copies = new JsonArray();
                for (var count = Count(fill["count"], $"{name}: a fill's count"); count > 0; count--)
                {
                    copies.Add(value.DeepClone());
                }
                envelope[key] = copies;
            }
        }
        return Encoding.UTF8.GetBytes(envelope.ToJsonString());
    }

    // The parts joined into the bytes of one answer: a string is its UTF-8 bytes, an integer from 0
    // to 255 one byte, and {unit, count} the unit's UTF-8 bytes count times.
    private static byte[] Join(JsonNode? body, string name)
    {
        if (body is not JsonArray parts)
        {
            throw new FormatException($"{name}: body is not a list of parts");
        }
        using var bytes = new MemoryStream();
        foreach (var part in parts)
        {
            switch (part)
            {
                case JsonValue text when text.GetValueKind() == JsonValueKind.String:
                    bytes.Write(Encoding.UTF8.GetBytes(text.GetValue<string>()));
                    break;
                case JsonValue number when number.GetValueKind() == JsonValueKind.Number
                    && number.TryGetValue<int>(out var one) && one is >= 0 and <= 255:
                    bytes.WriteByte((byte)one);
                    break;
                case JsonObject repeat:
                    Fields(repeat, $"{name}: a body part", "unit", "count");
                    var unit = Encoding.UTF8.GetBytes(Text(repeat["unit"], $"{name}: a body part's unit"));
                    for (var count = Count(repeat["count"], $"{name}: a body part's count"); count > 0; count--)
                    {
                        bytes.Write(unit);
                    }
                    break;
                default:
                    throw new FormatException($"{name}: a body part is not a string, a byte or a repeated unit");
            }
        }
        return bytes.ToArray();
    }

    private static JsonObject Fields(JsonNode? node, string what, params string[] known)
    {
        if (node is not JsonObject fields)
        {
            throw new FormatException($"{what} is not an object");
        }
        foreach (var (key, _) in fields)
        {
            if (!known.Contains(key))
            {
                throw new FormatException($"{what} holds the unknown key {key}");
            }
        }
        return fields;
    }

    private static string Text(JsonNode? node, string what) =>
        node is JsonValue value && value.GetValueKind() == JsonValueKind.String
            ? value.GetValue<string>()
            : throw new FormatException($"{what} is not a string");

    private static int Count(JsonNode? node, string what) =>
        node is JsonValue value && value.GetValueKind() == JsonValueKind.Number && value.TryGetValue<int>(out var count) && count >= 0
            ? count
            : throw new FormatException($"{what} is not a count");
}

/// <summary>A transport that answers the same bytes to every request.</summary>
internal sealed class Bytes(byte[] body, int status = 200) : HttpMessageHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var content = new ByteArrayContent(body);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return Task.FromResult(new HttpResponseMessage((HttpStatusCode)status) { Content = content });
    }
}
