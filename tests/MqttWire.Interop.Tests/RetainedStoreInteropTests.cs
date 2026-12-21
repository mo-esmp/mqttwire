using System.Text;
using Microsoft.Extensions.DependencyInjection;
using MQTTnet;
using MQTTnet.Protocol;
using MqttWire.Server;
using RetainedStore.Server;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Tests of a router's retained message store through the server and an independent client: the sample's handler,
/// a host that loads before it takes connections and stops the saving before it stops, and MQTTnet.
/// </summary>
public sealed class RetainedStoreInteropTests
{
    /// <summary>
    /// Proves that a message MQTTnet retains is there after the host restarts on the same store: the host is stopped
    /// after <see cref="MqttTopicRouter.StopRetainedAsync"/> returned 0, a new host loads the store, and MQTTnet is
    /// sent the payload, the retain flag and the Content Type when it subscribes.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_HostRestartsOnTheSameStore_ASubscriberIsSentTheMessage()
    {
        // Arrange
        MemoryStore store = new();
        MqttTopicRouter first = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
        await using (ServerHost host = await StartAsync(first))
        {
            IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
            MqttApplicationMessage message = new MqttApplicationMessageBuilder()
                .WithTopic("state/1")
                .WithPayload(Encoding.UTF8.GetBytes("on"))
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithRetainFlag()
                .WithContentType("text/plain")
                .Build();
            (await publisher.PublishAsync(message).WaitAsync(ServerHost.FailSafe)).IsSuccess.ShouldBeTrue();
            using CancellationTokenSource limit = new(ServerHost.FailSafe);
            (await first.StopRetainedAsync(limit.Token)).ShouldBe(0);
        }

        MqttTopicRouter second = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
        await using ServerHost restarted = await StartAsync(second);
        TaskCompletionSource<MqttApplicationMessage> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        IMqttClient subscriber = await restarted.ConnectMqttNetClientAsync("net-sub", args =>
        {
            received.TrySetResult(args.ApplicationMessage);
            return Task.CompletedTask;
        });

        // Act
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("state/1")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(ServerHost.FailSafe);
        MqttApplicationMessage retained = await received.Task.WaitAsync(ServerHost.FailSafe);

        // Assert
        Encoding.UTF8.GetString(retained.Payload).ShouldBe("on");
        retained.Retain.ShouldBeTrue();
        retained.ContentType.ShouldBe("text/plain");
        using CancellationTokenSource stop = new(ServerHost.FailSafe);
        (await second.StopRetainedAsync(stop.Token)).ShouldBe(0);
    }

    /// <summary>
    /// Starts a host with the sample's handler and a router, and loads the router before any client connects.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <returns>
    /// The running host.
    /// </returns>
    private static async Task<ServerHost> StartAsync(MqttTopicRouter router)
    {
        ServerHost host = await ServerHost.StartAsync<StateHandler>(new ServerHost.Setup
        {
            ConfigureBuilder = builder => builder.Services.AddSingleton(router),
        });
        await router.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe);
        return host;
    }

    /// <summary>
    /// A store in memory that outlives the hosts, as a file would: one record for each topic, copied as it is saved.
    /// </summary>
    private sealed class MemoryStore : IMqttRetainedMessageStore
    {
        /// <summary>
        /// The records, by the topic's bytes in hex.
        /// </summary>
        private readonly Dictionary<string, MqttRetainedRecord> _records = new(StringComparer.Ordinal);

        /// <summary>
        /// Gives a copy of the records.
        /// </summary>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// The records.
        /// </returns>
        public IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken)
        {
            lock (_records)
            {
                return _records.Values.ToArray().ToAsyncEnumerable();
            }
        }

        /// <summary>
        /// Applies a batch: each message is copied, each removal deletes.
        /// </summary>
        /// <param name="changes">
        /// The changes.
        /// </param>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// A completed task.
        /// </returns>
        public Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken)
        {
            lock (_records)
            {
                foreach (MqttRetainedChange change in changes)
                {
                    string key = Convert.ToHexString(change.Topic.Utf8);
                    if (change.Record is { } record)
                    {
                        _records[key] = new MqttRetainedRecord(record.Topic, record.Payload.ToArray(), record.QoS,
                            record.ExpiresAt, record.Properties);
                    }
                    else
                    {
                        _records.Remove(key);
                    }
                }
            }

            return Task.CompletedTask;
        }
    }
}
