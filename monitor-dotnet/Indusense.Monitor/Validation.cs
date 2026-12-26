using System.Globalization;
using System.Text;

namespace Indusense.Monitor;

/// <summary>The rules of services/ingestion/validate.py, in the same order and with the same messages, so the first
/// violation reported for a payload is identical. Returns null when the event is valid.</summary>
public static class Validator
{
    public static readonly IReadOnlySet<string> Metrics = new HashSet<string>
    {
        "temperature", "vibration", "pressure", "rpm", "current", "voltage", "power", "humidity", "acoustic_level",
    };

    public static string? Telemetry(TelemetryEvent e) =>
        RequireUuid("event_id", e.EventId)
        ?? RequireUuid("organization_id", e.OrganizationId)
        ?? RequireUuid("factory_id", e.FactoryId)
        ?? RequireUuid("production_line_id", e.ProductionLineId)
        ?? RequireUuid("machine_id", e.MachineId)
        ?? RequireUuid("device_id", e.DeviceId)
        ?? RequireUuid("sensor_id", e.SensorId)
        ?? (e.Timestamp is null ? "timestamp must not be empty" : null)
        ?? (e.SequenceNumber == 0 ? "sequence_number must be present and greater than zero" : null)
        ?? (Metrics.Contains(e.Metric) ? null : $"metric {PyRepr(e.Metric)} is not a recognized sensor metric")
        ?? (double.IsFinite(e.Value) ? null : $"value must be a finite number, got {PyFloat(e.Value)}")
        ?? (e.Unit.Length == 0 ? "unit must not be empty" : null);

    public static string? Machine(MachineEvent e) =>
        RequireUuid("organization_id", e.OrganizationId)
        ?? RequireUuid("factory_id", e.FactoryId)
        ?? RequireUuid("machine_id", e.MachineId)
        ?? (e.Timestamp is null ? "timestamp must not be empty" : null)
        ?? (e.Status.Length == 0 && e.EventType.Length == 0 ? "machine event must set either status or event_type" : null);

    /// <summary>Python's uuid.UUID(value): drops "urn:", "uuid:", surrounding braces and hyphens, then needs 32 hex
    /// digits. Python's int() would also take a sign, a "0x" prefix or underscores in those 32 characters; this port
    /// rejects them.</summary>
    public static string? RequireUuid(string field, string value)
    {
        if (value.Length == 0) return $"{field} must not be empty";
        var hex = value.Replace("urn:", "").Replace("uuid:", "").Trim('{', '}').Replace("-", "");
        string? problem = null;
        if (hex.Length != 32) problem = "badly formed hexadecimal UUID string";
        else if (!hex.All(Uri.IsHexDigit)) problem = $"invalid literal for int() with base 16: {PyRepr(hex)}";
        return problem is null ? null : $"{field} {PyRepr(value)} is not a valid UUID: {problem}";
    }

    /// <summary>Python's repr() of a string, as used by the !r in the Python messages.</summary>
    public static string PyRepr(string s)
    {
        var quote = s.Contains('\'') && !s.Contains('"') ? '"' : '\'';
        var sb = new StringBuilder().Append(quote);
        foreach (var c in s)
        {
            switch (c)
            {
                case '\\': sb.Append(@"\\"); break;
                case '\n': sb.Append(@"\n"); break;
                case '\r': sb.Append(@"\r"); break;
                case '\t': sb.Append(@"\t"); break;
                default:
                    if (c == quote) sb.Append('\\').Append(c);
                    else if (c < 0x20 || c == 0x7f) sb.Append(@"\x").Append(((int)c).ToString("x2"));
                    else sb.Append(c);
                    break;
            }
        }
        return sb.Append(quote).ToString();
    }

    /// <summary>How Python prints a non-finite float.</summary>
    public static string PyFloat(double v) =>
        double.IsNaN(v) ? "nan" : double.IsPositiveInfinity(v) ? "inf" : double.IsNegativeInfinity(v) ? "-inf"
        : v.ToString("R", CultureInfo.InvariantCulture);
}
