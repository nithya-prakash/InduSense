using System.Buffers;
using MQTTnet;
using MQTTnet.Protocol;

namespace Indusense.Monitor;

public sealed record MonitorOptions(string Host, int Port, string? Username, string? Password, int Qos);

/// <summary>Subscribes to the same topics as the ingestion service and feeds every message to <see cref="Stats"/>.
/// It is an ordinary extra subscriber: every subscriber gets its own copy, so ingestion receives the same messages.</summary>
public sealed class MqttMonitor(MonitorOptions options, Stats stats)
{
    /// <summary>Connects, subscribes and counts until <paramref name="stop"/> is cancelled.
    /// Throws if the broker can't be reached or refuses the subscription.</summary>
    public async Task RunAsync(CancellationToken stop, Action? subscribed = null)
    {
        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        client.ApplicationMessageReceivedAsync += e =>
        {
            stats.Handle(e.ApplicationMessage.Topic, e.ApplicationMessage.Payload.ToArray());
            return Task.CompletedTask;
        };

        var connect = new MqttClientOptionsBuilder()
            .WithTcpServer(options.Host, options.Port)
            .WithClientId($"indusense-monitor-dotnet-{Guid.NewGuid():N}"[..36])
            .WithCleanSession()
            .WithTimeout(TimeSpan.FromSeconds(10));
        if (!string.IsNullOrEmpty(options.Username))
            connect = connect.WithCredentials(options.Username, options.Password);
        await client.ConnectAsync(connect.Build(), stop);

        var subscribe = factory.CreateSubscribeOptionsBuilder();
        foreach (var filter in Topics.Filters)
            subscribe = subscribe.WithTopicFilter(filter, (MqttQualityOfServiceLevel)options.Qos);
        var granted = await client.SubscribeAsync(subscribe.Build(), stop);
        var refused = granted.Items.Where(i => (int)i.ResultCode > 2).Select(i => i.TopicFilter.Topic).ToList();
        if (refused.Count > 0)
            throw new InvalidOperationException($"broker refused the subscription to {string.Join(", ", refused)}");
        subscribed?.Invoke();

        try
        {
            await Task.Delay(Timeout.Infinite, stop);
        }
        catch (OperationCanceledException)
        {
        }
        await client.DisconnectAsync(new MqttClientDisconnectOptionsBuilder().Build(), CancellationToken.None);
    }
}
