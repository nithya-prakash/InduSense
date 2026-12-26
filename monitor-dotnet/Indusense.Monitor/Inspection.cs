using System.Text.Json.Serialization;

namespace Indusense.Monitor;

public enum Outcome { Valid, Invalid, Malformed }

public sealed record Inspection(string Kind, Outcome Outcome, string? Error, string? Metric);

public static class Topics
{
    /// <summary>The three subscriptions of services/ingestion/mqtt_client.py.</summary>
    public static readonly string[] Filters =
    [
        "factory/+/machine/+/sensor/+/telemetry",
        "factory/+/machine/+/status",
        "factory/+/machine/+/events",
    ];

    /// <summary>telemetry, status or events, decided by the topic's ending as ingestion does; null for anything else.</summary>
    public static string? Kind(string topic) =>
        topic.EndsWith("/telemetry", StringComparison.Ordinal) ? "telemetry"
        : topic.EndsWith("/status", StringComparison.Ordinal) ? "status"
        : topic.EndsWith("/events", StringComparison.Ordinal) ? "events"
        : null;

    /// <summary>The {machine} segment of factory/{factory}/machine/{machine}/..., or null.</summary>
    public static string? MachineId(string topic)
    {
        var parts = topic.Split('/');
        return parts.Length >= 4 && parts[0] == "factory" && parts[2] == "machine" ? parts[3] : null;
    }
}

public static class Inspector
{
    /// <summary>Parses and validates one payload the way ingestion does for that kind of topic.</summary>
    public static Inspection Inspect(string kind, ReadOnlySpan<byte> payload)
    {
        try
        {
            if (kind == "telemetry")
            {
                var telemetry = Payloads.ParseTelemetry(payload);
                var error = Validator.Telemetry(telemetry);
                return new(kind, error is null ? Outcome.Valid : Outcome.Invalid, error, telemetry.Metric);
            }
            var machine = Payloads.ParseMachineEvent(payload);
            var machineError = Validator.Machine(machine);
            return new(kind, machineError is null ? Outcome.Valid : Outcome.Invalid, machineError, null);
        }
        catch (MalformedPayloadException exc)
        {
            return new(kind, Outcome.Malformed, exc.Message, null);
        }
    }
}

/// <summary>Running counts for everything the monitor has received. Thread-safe.</summary>
public sealed class Stats(TimeProvider clock)
{
    public const int MaxExamples = 5;
    private readonly Lock _lock = new();
    private readonly DateTimeOffset _started = clock.GetUtcNow();
    private readonly Dictionary<string, KindCounts> _kinds = new()
    {
        ["telemetry"] = new(), ["status"] = new(), ["events"] = new(),
    };
    private readonly SortedDictionary<string, long> _metrics = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _machines = new(StringComparer.Ordinal);
    private readonly List<Problem> _examples = [];

    public Stats() : this(TimeProvider.System) { }

    /// <summary>Counts one message. Returns null for a topic the monitor does not subscribe to.</summary>
    public Inspection? Handle(string topic, ReadOnlySpan<byte> payload)
    {
        var kind = Topics.Kind(topic);
        if (kind is null) return null;
        var result = Inspector.Inspect(kind, payload);
        var machine = Topics.MachineId(topic);
        lock (_lock)
        {
            var counts = _kinds[kind];
            counts.Received++;
            switch (result.Outcome)
            {
                case Outcome.Valid: counts.Valid++; break;
                case Outcome.Invalid: counts.Invalid++; break;
                default: counts.Malformed++; break;
            }
            if (result is { Outcome: Outcome.Valid, Metric: not null })
                _metrics[result.Metric] = _metrics.GetValueOrDefault(result.Metric) + 1;
            if (machine is not null)
                _machines[machine] = _machines.GetValueOrDefault(machine) + 1;
            if (result.Outcome != Outcome.Valid && _examples.Count < MaxExamples)
                _examples.Add(new(topic, result.Outcome.ToString().ToLowerInvariant(), result.Error!));
        }
        return result;
    }

    public Report Snapshot()
    {
        lock (_lock)
        {
            var seconds = Math.Max((clock.GetUtcNow() - _started).TotalSeconds, 1e-9);
            var kinds = _kinds.ToDictionary(k => k.Key, k => k.Value with { });
            var received = kinds.Values.Sum(k => k.Received);
            var busiest = _machines.OrderByDescending(m => m.Value).ThenBy(m => m.Key, StringComparer.Ordinal).Take(3)
                .Select(m => new MachineCount(m.Key, m.Value)).ToList();
            return new Report(Math.Round(seconds, 1), received, Math.Round(received / seconds, 1), kinds,
                new SortedDictionary<string, long>(_metrics), _machines.Count, busiest, [.. _examples]);
        }
    }
}

public sealed record KindCounts
{
    public long Received { get; set; }
    public long Valid { get; set; }
    public long Invalid { get; set; }
    public long Malformed { get; set; }
}

public sealed record Problem(string Topic, string Outcome, string Error);

public sealed record MachineCount(string MachineId, long Messages);

public sealed record Report(
    double Seconds,
    long Received,
    double PerSecond,
    Dictionary<string, KindCounts> Kinds,
    SortedDictionary<string, long> ValidTelemetryByMetric,
    int Machines,
    List<MachineCount> BusiestMachines,
    List<Problem> FirstProblems)
{
    [JsonIgnore] public long Problems => Kinds.Values.Sum(k => k.Invalid + k.Malformed);
}
