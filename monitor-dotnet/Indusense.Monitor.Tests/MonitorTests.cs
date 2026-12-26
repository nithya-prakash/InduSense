using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Indusense.Monitor;
using MQTTnet;
using MQTTnet.Server;
using Xunit;

namespace Indusense.Monitor.Tests;

internal sealed class ManualClock(DateTimeOffset start) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = start;
    public override DateTimeOffset GetUtcNow() => Now;
}

internal static class Messages
{
    public const string Factory = "2b3c4d5e-6f70-4812-9a3b-4c5d6e7f8091";
    public const string Machine = "4d5e6f70-8192-4a34-bc5d-6e7f8091a2b3";

    public static string TelemetryTopic(string machine = Machine) =>
        $"factory/{Factory}/machine/{machine}/sensor/6f708192-a3b4-4c56-9e7f-8091a2b3c4d5/telemetry";

    public static byte[] Telemetry(string metric = "temperature", long sequence = 1) => JsonSerializer.SerializeToUtf8Bytes(new
    {
        event_id = Guid.NewGuid().ToString(), organization_id = Guid.NewGuid().ToString(), factory_id = Factory,
        production_line_id = Guid.NewGuid().ToString(), machine_id = Machine, device_id = Guid.NewGuid().ToString(),
        sensor_id = Guid.NewGuid().ToString(), timestamp = "2026-12-24T10:00:00Z", sequence_number = sequence,
        metric, value = 42.5, unit = "celsius",
    });

    public static byte[] Status(string status = "RUNNING") => JsonSerializer.SerializeToUtf8Bytes(new
    {
        organization_id = Guid.NewGuid().ToString(), factory_id = Factory, machine_id = Machine,
        timestamp = "2026-12-24T10:00:00Z", status,
    });
}

public class TopicTests
{
    [Theory]
    [InlineData("factory/f/machine/m/sensor/s/telemetry", "telemetry")]
    [InlineData("factory/f/machine/m/status", "status")]
    [InlineData("factory/f/machine/m/events", "events")]
    [InlineData("factory/f/machine/m/telemetry/raw", null)]
    [InlineData("$SYS/broker/uptime", null)]
    public void KindFollowsTheTopicEnding(string topic, string? kind) => Assert.Equal(kind, Topics.Kind(topic));

    [Theory]
    [InlineData("factory/f1/machine/m7/sensor/s/telemetry", "m7")]
    [InlineData("factory/f1/machine/m7/status", "m7")]
    [InlineData("plant/f1/machine/m7/status", null)]
    [InlineData("factory/f1", null)]
    public void MachineIdComesFromTheTopic(string topic, string? machine) => Assert.Equal(machine, Topics.MachineId(topic));
}

public class StatsTests
{
    [Fact]
    public void CountsByKindOutcomeMetricAndMachine()
    {
        var clock = new ManualClock(DateTimeOffset.UnixEpoch);
        var stats = new Stats(clock);
        stats.Handle(Messages.TelemetryTopic(), Messages.Telemetry("temperature"));
        stats.Handle(Messages.TelemetryTopic(), Messages.Telemetry("vibration"));
        stats.Handle(Messages.TelemetryTopic("other-machine"), Messages.Telemetry("banana_ripeness"));
        stats.Handle(Messages.TelemetryTopic(), Messages.Telemetry(sequence: 0));
        stats.Handle($"factory/{Messages.Factory}/machine/{Messages.Machine}/status", Messages.Status());
        stats.Handle($"factory/{Messages.Factory}/machine/{Messages.Machine}/events", "{oops"u8);
        Assert.Null(stats.Handle("some/other/topic", Messages.Telemetry()));
        clock.Now = clock.Now.AddSeconds(2);

        var r = stats.Snapshot();

        Assert.Equal(6, r.Received);
        Assert.Equal(3.0, r.PerSecond);
        Assert.Equal(new KindCounts { Received = 4, Valid = 2, Invalid = 2 }, r.Kinds["telemetry"]);
        Assert.Equal(new KindCounts { Received = 1, Valid = 1 }, r.Kinds["status"]);
        Assert.Equal(new KindCounts { Received = 1, Malformed = 1 }, r.Kinds["events"]);
        Assert.Equal(["temperature", "vibration"], r.ValidTelemetryByMetric.Keys);
        Assert.Equal(2, r.Machines);
        Assert.Equal(new MachineCount(Messages.Machine, 5), r.BusiestMachines[0]);
        Assert.Equal(3, r.Problems);
        Assert.Equal("metric 'banana_ripeness' is not a recognized sensor metric", r.FirstProblems[0].Error);
        Assert.Equal("malformed", r.FirstProblems[2].Outcome);
    }

    [Fact]
    public void KeepsOnlyTheFirstFiveProblems()
    {
        var stats = new Stats();
        for (var i = 0; i < 8; i++) stats.Handle(Messages.TelemetryTopic(), Messages.Telemetry(metric: $"m{i}"));
        var r = stats.Snapshot();
        Assert.Equal(8, r.Problems);
        Assert.Equal(Stats.MaxExamples, r.FirstProblems.Count);
        Assert.Contains("'m0'", r.FirstProblems[0].Error);
    }
}

public class CliTests
{
    private static Func<string, string?> Env(params (string Key, string Value)[] vars) =>
        key => vars.FirstOrDefault(v => v.Key == key).Value;

    [Fact]
    public void DefaultsComeFromTheEnvironment()
    {
        var cli = Cli.Parse([], Env(("MQTT_BROKER_HOST", "mosquitto"), ("MQTT_BROKER_PORT", "11883"), ("MQTT_QOS", "0"),
            ("MQTT_USERNAME", "u"), ("MQTT_PASSWORD", "p")));
        Assert.Equal(new MonitorOptions("mosquitto", 11883, "u", "p", 0), cli.Mqtt);
        Assert.Null(cli.Duration);
        Assert.Equal(TimeSpan.FromSeconds(10), cli.Interval);
    }

    [Fact]
    public void FlagsOverrideTheEnvironment()
    {
        var cli = Cli.Parse(["--host", "h", "--port", "1884", "--duration", "60", "--interval", "0", "--json"],
            Env(("MQTT_BROKER_HOST", "mosquitto")));
        Assert.Equal(("h", 1884), (cli.Mqtt.Host, cli.Mqtt.Port));
        Assert.Equal(TimeSpan.FromSeconds(60), cli.Duration);
        Assert.Null(cli.Interval);
        Assert.True(cli.Json);
    }

    [Theory]
    [InlineData("--port", "0")]
    [InlineData("--port", "http")]
    [InlineData("--duration", "-5")]
    [InlineData("--verbose", "x")]
    public void BadArgumentsAreRejected(string flag, string value) =>
        Assert.Throws<ArgumentException>(() => Cli.Parse([flag, value], Env()));

    [Fact]
    public async Task UsageErrorExitsWithTwoWithoutTouchingTheNetwork()
    {
        var (stdout, stderr) = (new StringWriter(), new StringWriter());
        Assert.Equal(2, await Cli.RunAsync(["--port", "x"], Env(), stdout, stderr));
        Assert.Contains("--port must be a whole number", stderr.ToString());
    }

    [Fact]
    public async Task UnreachableBrokerExitsWithTwoAndNeverPrintsThePassword()
    {
        var (stdout, stderr) = (new StringWriter(), new StringWriter());
        var code = await Cli.RunAsync(["--port", FreePort().ToString(), "--duration", "5", "--interval", "0"],
            Env(("MQTT_PASSWORD", "s3cret-value")), stdout, stderr);
        Assert.Equal(2, code);
        Assert.DoesNotContain("s3cret-value", stderr.ToString() + stdout);
    }

    internal static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

/// <summary>A real MQTT round trip: an in-process broker, the monitor subscribed to it, messages published by a client.</summary>
public class MqttEndToEndTests
{
    [Fact]
    public async Task CountsWhatIsPublishedOnTheIngestionTopics()
    {
        var port = CliTests.FreePort();
        var serverFactory = new MqttServerFactory();
        using var server = serverFactory.CreateMqttServer(
            new MqttServerOptionsBuilder().WithDefaultEndpoint().WithDefaultEndpointPort(port).Build());
        await server.StartAsync();

        var stats = new Stats();
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var subscribed = new TaskCompletionSource();
        var monitor = new MqttMonitor(new MonitorOptions("127.0.0.1", port, null, null, 1), stats)
            .RunAsync(stop.Token, () => subscribed.TrySetResult());
        await subscribed.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var clientFactory = new MqttClientFactory();
        using var publisher = clientFactory.CreateMqttClient();
        await publisher.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", port).Build());
        async Task Publish(string topic, byte[] payload) =>
            await publisher.PublishAsync(new MqttApplicationMessageBuilder().WithTopic(topic).WithPayload(payload)
                .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtLeastOnce).Build());
        for (var i = 1; i <= 20; i++) await Publish(Messages.TelemetryTopic(), Messages.Telemetry(sequence: i));
        await Publish(Messages.TelemetryTopic(), Messages.Telemetry(metric: "banana_ripeness"));
        await Publish($"factory/{Messages.Factory}/machine/{Messages.Machine}/status", Messages.Status());
        await Publish("factory/x/machine/y/other", Messages.Status());  // not subscribed: never arrives

        while (stats.Snapshot().Received < 22 && !stop.IsCancellationRequested) await Task.Delay(20);
        await Task.Delay(200);  // anything extra would arrive now
        stop.Cancel();
        await monitor;

        var r = stats.Snapshot();
        Assert.Equal(22, r.Received);
        Assert.Equal(new KindCounts { Received = 21, Valid = 20, Invalid = 1 }, r.Kinds["telemetry"]);
        Assert.Equal(new KindCounts { Received = 1, Valid = 1 }, r.Kinds["status"]);
        await server.StopAsync();
    }
}
