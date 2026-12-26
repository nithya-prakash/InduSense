using System.Globalization;
using System.Text.Json;

namespace Indusense.Monitor;

/// <summary>Telemetry on factory/{f}/machine/{m}/sensor/{s}/telemetry (shared/events.py TelemetryEvent).
/// Missing fields keep the same defaults as the Python model.</summary>
public sealed class TelemetryEvent
{
    public string EventId { get; set; } = "";
    public string OrganizationId { get; set; } = "";
    public string FactoryId { get; set; } = "";
    public string ProductionLineId { get; set; } = "";
    public string MachineId { get; set; } = "";
    public string DeviceId { get; set; } = "";
    public string SensorId { get; set; } = "";
    public DateTimeOffset? Timestamp { get; set; }
    public long SequenceNumber { get; set; }
    public string Metric { get; set; } = "";
    public double Value { get; set; }
    public string Unit { get; set; } = "";
}

/// <summary>Status or event message on factory/{f}/machine/{m}/status or /events (shared/events.py MachineEvent).</summary>
public sealed class MachineEvent
{
    public string OrganizationId { get; set; } = "";
    public string FactoryId { get; set; } = "";
    public string MachineId { get; set; } = "";
    public string DeviceId { get; set; } = "";
    public string SensorId { get; set; } = "";
    public string Status { get; set; } = "";
    public string EventType { get; set; } = "";
    public DateTimeOffset? Timestamp { get; set; }
}

/// <summary>The payload does not parse into the model: what ingestion counts as a parse failure, not a validation error.</summary>
public sealed class MalformedPayloadException(string message) : Exception(message);

/// <summary>Parses payloads with the same lax type rules as the Python (pydantic) models, for the shapes in
/// shared/contracts/ingestion_validation_cases.json: strings must be JSON strings, numbers may also come as numeric
/// strings, unknown fields are ignored.</summary>
public static class Payloads
{
    public static TelemetryEvent ParseTelemetry(ReadOnlySpan<byte> json)
    {
        var evt = new TelemetryEvent();
        foreach (var field in Fields(json))
        {
            switch (field.Name)
            {
                case "event_id": evt.EventId = Str(field); break;
                case "organization_id": evt.OrganizationId = Str(field); break;
                case "factory_id": evt.FactoryId = Str(field); break;
                case "production_line_id": evt.ProductionLineId = Str(field); break;
                case "machine_id": evt.MachineId = Str(field); break;
                case "device_id": evt.DeviceId = Str(field); break;
                case "sensor_id": evt.SensorId = Str(field); break;
                case "timestamp": evt.Timestamp = Time(field); break;
                case "sequence_number": evt.SequenceNumber = Int(field); break;
                case "metric": evt.Metric = Str(field); break;
                case "value": evt.Value = Float(field); break;
                case "unit": evt.Unit = Str(field); break;
            }
        }
        return evt;
    }

    public static MachineEvent ParseMachineEvent(ReadOnlySpan<byte> json)
    {
        var evt = new MachineEvent();
        foreach (var field in Fields(json))
        {
            switch (field.Name)
            {
                case "organization_id": evt.OrganizationId = Str(field); break;
                case "factory_id": evt.FactoryId = Str(field); break;
                case "machine_id": evt.MachineId = Str(field); break;
                case "device_id": evt.DeviceId = Str(field); break;
                case "sensor_id": evt.SensorId = Str(field); break;
                case "status": evt.Status = Str(field); break;
                case "event_type": evt.EventType = Str(field); break;
                case "timestamp": evt.Timestamp = Time(field); break;
            }
        }
        return evt;
    }

    private static List<JsonProperty> Fields(ReadOnlySpan<byte> json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json.ToArray());
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
                throw new MalformedPayloadException("payload is not a JSON object");
            // Clone so the values outlive the document; with duplicate keys the last one wins, as in Python.
            return doc.RootElement.Clone().EnumerateObject().ToList();
        }
        catch (JsonException exc)
        {
            throw new MalformedPayloadException($"invalid JSON: {exc.Message}");
        }
    }

    private static string Str(JsonProperty f) =>
        f.Value.ValueKind == JsonValueKind.String
            ? f.Value.GetString()!
            : throw new MalformedPayloadException($"{f.Name} must be a string");

    private static long Int(JsonProperty f)
    {
        var v = f.Value;
        if (v.ValueKind == JsonValueKind.Number)
        {
            if (v.TryGetInt64(out var i)) return i;
            var d = v.GetDouble();
            if (double.IsFinite(d) && d == Math.Floor(d) && Math.Abs(d) < 9e15) return (long)d;  // 3.0 is fine, 3.5 is not
        }
        else if (v.ValueKind == JsonValueKind.String &&
                 long.TryParse(v.GetString()!.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var s))
        {
            return s;
        }
        throw new MalformedPayloadException($"{f.Name} must be a whole number");
    }

    private static double Float(JsonProperty f)
    {
        var v = f.Value;
        if (v.ValueKind == JsonValueKind.Number) return v.GetDouble();
        if (v.ValueKind == JsonValueKind.String)
        {
            var s = v.GetString()!.Trim().ToLowerInvariant();
            switch (s)
            {
                case "inf" or "+inf" or "infinity" or "+infinity": return double.PositiveInfinity;
                case "-inf" or "-infinity": return double.NegativeInfinity;
                case "nan" or "+nan" or "-nan": return double.NaN;
            }
            if (double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)) return d;
        }
        throw new MalformedPayloadException($"{f.Name} must be a number");
    }

    private static DateTimeOffset? Time(JsonProperty f)
    {
        var v = f.Value;
        switch (v.ValueKind)
        {
            case JsonValueKind.Null:
                return null;
            case JsonValueKind.Number:
                // Like pydantic: a number is Unix time, in milliseconds when it is too large for seconds.
                var n = v.GetDouble();
                var seconds = Math.Abs(n) > 2e10 ? n / 1000 : n;
                return DateTimeOffset.UnixEpoch.AddSeconds(seconds);
            case JsonValueKind.String when DateTimeOffset.TryParse(v.GetString(), CultureInfo.InvariantCulture,
                                                                   DateTimeStyles.AssumeUniversal, out var t):
                return t;
            default:
                throw new MalformedPayloadException($"{f.Name} must be a date and time");
        }
    }
}
