using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Indusense.Monitor;
using Xunit;

namespace Indusense.Monitor.Tests;

/// <summary>The cases of services/ingestion/tests/test_validate.py, ported, plus the Python-specific details.</summary>
public class ValidationTests
{
    private static TelemetryEvent ValidTelemetry() => new()
    {
        EventId = Guid.NewGuid().ToString(), OrganizationId = Guid.NewGuid().ToString(), FactoryId = Guid.NewGuid().ToString(),
        ProductionLineId = Guid.NewGuid().ToString(), MachineId = Guid.NewGuid().ToString(), DeviceId = Guid.NewGuid().ToString(),
        SensorId = Guid.NewGuid().ToString(), Timestamp = DateTimeOffset.UtcNow, SequenceNumber = 1, Metric = "temperature",
        Value = 42.5, Unit = "celsius",
    };

    [Fact] public void AcceptsWellFormedEvent() => Assert.Null(Validator.Telemetry(ValidTelemetry()));

    [Fact]
    public void RejectsBadUuid()
    {
        var e = ValidTelemetry(); e.DeviceId = "not-a-uuid";
        Assert.Equal("device_id 'not-a-uuid' is not a valid UUID: badly formed hexadecimal UUID string", Validator.Telemetry(e));
    }

    [Fact] public void RejectsMissingUuid() { var e = ValidTelemetry(); e.SensorId = ""; Assert.Equal("sensor_id must not be empty", Validator.Telemetry(e)); }
    [Fact] public void RejectsMissingTimestamp() { var e = ValidTelemetry(); e.Timestamp = null; Assert.Equal("timestamp must not be empty", Validator.Telemetry(e)); }

    [Fact]
    public void RejectsZeroSequenceNumber()
    {
        var e = ValidTelemetry(); e.SequenceNumber = 0;
        Assert.Equal("sequence_number must be present and greater than zero", Validator.Telemetry(e));
    }

    [Fact]
    public void RejectsUnknownMetric()
    {
        var e = ValidTelemetry(); e.Metric = "banana_ripeness";
        Assert.Equal("metric 'banana_ripeness' is not a recognized sensor metric", Validator.Telemetry(e));
    }

    [Theory]
    [InlineData(double.PositiveInfinity, "inf")]
    [InlineData(double.NegativeInfinity, "-inf")]
    [InlineData(double.NaN, "nan")]
    public void RejectsNonFiniteValue(double value, string printed)
    {
        var e = ValidTelemetry(); e.Value = value;
        Assert.Equal($"value must be a finite number, got {printed}", Validator.Telemetry(e));
    }

    [Fact] public void RejectsEmptyUnit() { var e = ValidTelemetry(); e.Unit = ""; Assert.Equal("unit must not be empty", Validator.Telemetry(e)); }

    [Fact]
    public void MachineEventNeedsStatusOrEventType()
    {
        var e = new MachineEvent
        {
            OrganizationId = Guid.NewGuid().ToString(), FactoryId = Guid.NewGuid().ToString(),
            MachineId = Guid.NewGuid().ToString(), Timestamp = DateTimeOffset.UtcNow,
        };
        Assert.Equal("machine event must set either status or event_type", Validator.Machine(e));
        e.Status = "RUNNING";
        Assert.Null(Validator.Machine(e));
    }

    [Theory]
    [InlineData("abc", "'abc'")]
    [InlineData("it's", "\"it's\"")]
    [InlineData("say \"hi\" it's", "'say \"hi\" it\\'s'")]
    [InlineData("a\\b\nc\u0001", "'a\\\\b\\nc\\x01'")]
    public void QuotesLikePythonRepr(string input, string expected) => Assert.Equal(expected, Validator.PyRepr(input));
}

/// <summary>shared/contracts/ingestion_validation_cases.json: the same file services/ingestion checks against validate.py.</summary>
public class ContractTests
{
    public static TheoryData<string> CaseNames()
    {
        var data = new TheoryData<string>();
        foreach (var c in Cases()) data.Add(c["name"]!.GetValue<string>());
        return data;
    }

    [Theory]
    [MemberData(nameof(CaseNames))]
    public void SameOutcomeAndMessageAsPython(string name)
    {
        var c = Cases().Single(x => x["name"]!.GetValue<string>() == name);
        var payload = c["raw"] is { } raw ? raw.GetValue<string>() : c["payload"]!.ToJsonString();
        var kind = c["kind"]!.GetValue<string>() == "telemetry" ? "telemetry" : "status";

        var result = Inspector.Inspect(kind, Encoding.UTF8.GetBytes(payload));

        var expected = c["outcome"]!.GetValue<string>();
        Assert.Equal(expected, result.Outcome.ToString().ToLowerInvariant());
        if (expected == "invalid") Assert.Equal(c["error"]!.GetValue<string>(), result.Error);
    }

    [Fact]
    public void TheFileHasEveryOutcome()
    {
        var outcomes = Cases().Select(c => c["outcome"]!.GetValue<string>()).ToHashSet();
        Assert.Equal(["invalid", "malformed", "valid"], outcomes.Order());
    }

    private static List<JsonNode> Cases()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var path = Path.Combine(dir.FullName, "shared", "contracts", "ingestion_validation_cases.json");
            if (File.Exists(path)) return JsonNode.Parse(File.ReadAllText(path))!["cases"]!.AsArray().Select(n => n!).ToList();
        }
        throw new FileNotFoundException("shared/contracts/ingestion_validation_cases.json not found above the test directory");
    }
}
