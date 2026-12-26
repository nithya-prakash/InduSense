using System.Globalization;
using System.Text.Json;
using Indusense.Monitor;

return await Cli.RunAsync(args, Environment.GetEnvironmentVariable, Console.Out, Console.Error);

namespace Indusense.Monitor
{
    public sealed record CliArgs(MonitorOptions Mqtt, TimeSpan? Duration, TimeSpan? Interval, bool Json);

    public static class Cli
    {
        public const string Usage = """
            usage: indusense-monitor [--host H] [--port P] [--duration SECONDS] [--interval SECONDS] [--json]

            Reads InduSense's MQTT telemetry, status and event topics, checks every message with the
            ingestion service's rules and reports counts per topic kind, metric and machine.

              --host, --port   broker (default: MQTT_BROKER_HOST / MQTT_BROKER_PORT, else localhost:1883)
              --duration       stop after this many seconds and print a report (default: run until Ctrl-C)
              --interval       print a progress line this often (default 10; 0 = never)
              --json           print the final report as JSON
            MQTT_USERNAME, MQTT_PASSWORD and MQTT_QOS (default 1) are read from the environment.

            exit code: 0 every message valid, 1 invalid or malformed messages seen, 2 usage or connection error
            """;

        public static CliArgs Parse(string[] args, Func<string, string?> env)
        {
            string host = env("MQTT_BROKER_HOST") is { Length: > 0 } h ? h : "localhost";
            int port = ParseInt("MQTT_BROKER_PORT", env("MQTT_BROKER_PORT") ?? "1883", 1, 65535);
            int qos = ParseInt("MQTT_QOS", env("MQTT_QOS") ?? "1", 0, 2);
            TimeSpan? duration = null, interval = TimeSpan.FromSeconds(10);
            bool json = false;
            for (var i = 0; i < args.Length; i++)
            {
                string Next() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"{args[i]} needs a value");
                switch (args[i])
                {
                    case "--host": host = Next(); break;
                    case "--port": port = ParseInt("--port", Next(), 1, 65535); break;
                    case "--duration": duration = TimeSpan.FromSeconds(ParseInt("--duration", Next(), 1, 86_400)); break;
                    case "--interval":
                        var s = ParseInt("--interval", Next(), 0, 86_400);
                        interval = s == 0 ? null : TimeSpan.FromSeconds(s);
                        break;
                    case "--json": json = true; break;
                    default: throw new ArgumentException($"unknown argument {args[i]}");
                }
            }
            return new CliArgs(new MonitorOptions(host, port, env("MQTT_USERNAME"), env("MQTT_PASSWORD"), qos), duration, interval, json);
        }

        private static int ParseInt(string name, string value, int min, int max) =>
            int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n >= min && n <= max
                ? n
                : throw new ArgumentException($"{name} must be a whole number from {min} to {max}");

        public static async Task<int> RunAsync(string[] args, Func<string, string?> env, TextWriter stdout, TextWriter stderr)
        {
            if (args is ["--help"] or ["-h"])
            {
                await stdout.WriteLineAsync(Usage);
                return 0;
            }
            CliArgs cli;
            try
            {
                cli = Parse(args, env);
            }
            catch (ArgumentException exc)
            {
                await stderr.WriteLineAsync($"error: {exc.Message}\n\n{Usage}");
                return 2;
            }

            using var stop = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
            if (cli.Duration is { } d) stop.CancelAfter(d);

            var stats = new Stats();
            using var progress = cli.Interval is { } every
                ? new Timer(_ => stderr.WriteLine(ProgressLine(stats.Snapshot())), null, every, every)
                : null;
            try
            {
                await new MqttMonitor(cli.Mqtt, stats).RunAsync(stop.Token, () =>
                    stderr.WriteLine($"subscribed to {cli.Mqtt.Host}:{cli.Mqtt.Port}: {string.Join(", ", Topics.Filters)}"));
            }
            catch (Exception exc) when (exc is not OperationCanceledException)
            {
                // Never print the options: they may hold the password.
                await stderr.WriteLineAsync($"error: {cli.Mqtt.Host}:{cli.Mqtt.Port}: {exc.Message}");
                return 2;
            }

            var report = stats.Snapshot();
            await stdout.WriteLineAsync(cli.Json ? JsonSerializer.Serialize(report, JsonOptions) : Text(report));
            return report.Problems == 0 ? 0 : 1;
        }

        public static readonly JsonSerializerOptions JsonOptions = new()
        {
            WriteIndented = true,
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        };

        public static string ProgressLine(Report r) =>
            $"{DateTime.Now:HH:mm:ss} received {r.Received} ({r.PerSecond:0.0}/s): " +
            string.Join(", ", r.Kinds.Select(k => $"{k.Key} {k.Value.Received}")) + $" | problems {r.Problems}";

        public static string Text(Report r)
        {
            var lines = new List<string>
            {
                $"{r.Received} messages in {r.Seconds:0.0} s ({r.PerSecond:0.0}/s) from {r.Machines} machines",
                "",
                $"{"topic",-10} {"received",9} {"valid",9} {"invalid",8} {"malformed",10}",
            };
            lines.AddRange(r.Kinds.Select(k =>
                $"{k.Key,-10} {k.Value.Received,9} {k.Value.Valid,9} {k.Value.Invalid,8} {k.Value.Malformed,10}"));
            lines.Add("");
            lines.Add("valid telemetry by metric: " +
                      (r.ValidTelemetryByMetric.Count == 0 ? "none" : string.Join(", ", r.ValidTelemetryByMetric.Select(m => $"{m.Key} {m.Value}"))));
            if (r.FirstProblems.Count > 0)
            {
                lines.Add("");
                lines.Add($"first {r.FirstProblems.Count} problems:");
                lines.AddRange(r.FirstProblems.Select(p => $"  {p.Outcome}: {p.Error}  ({p.Topic})"));
            }
            return string.Join('\n', lines);
        }
    }
}
