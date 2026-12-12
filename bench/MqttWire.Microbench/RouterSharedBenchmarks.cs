using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what a publish to a group of shared subscribers costs the router beside one to a plain subscriber: the
/// group's slot is found in the topic's route, a member is picked by the policy, and the message is sent to that one.
/// Each publish writes one delivery in both, so the difference is the pick. A third case is the overlap of MQTT 4.8.2:
/// one connection subscribed to a topic plainly and through two groups, sent three copies. The recipients are real
/// connections of a server whose links take every write at once. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RouterSharedBenchmarks
{
    /// <summary>
    /// The payload of every message.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttTopicRouter _router = null!;

    /// <summary>
    /// Gets or sets the number of members of the group.
    /// </summary>
    [Params(2, 10)]
    public int Members { get; set; }

    /// <summary>
    /// Gets or sets how the group picks its member.
    /// </summary>
    [Params(MqttSharedSubscriptionPolicy.RoundRobin, MqttSharedSubscriptionPolicy.LeastQueued,
        MqttSharedSubscriptionPolicy.Random)]
    public MqttSharedSubscriptionPolicy Policy { get; set; }

    /// <summary>
    /// Starts the server and subscribes the connections: one plainly to <c>groups/single</c>, the members to the
    /// group of <c>groups/shared</c>, and one to <c>groups/overlap</c> plainly and through two groups.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections();
        _router = new MqttTopicRouter(new MqttTopicRouterOptions
        {
            SharedSubscriptions = true,
            SharedSubscriptionPolicy = Policy,
        });
        Subscribe(_server.Connect("single"), "groups/single");
        for (int i = 0; i < Members; i++)
        {
            Subscribe(_server.Connect($"member{i}"), "$share/workers/groups/shared");
        }

        MqttWireConnection overlap = _server.Connect("overlap");
        Subscribe(overlap, "groups/overlap");
        Subscribe(overlap, "$share/workers/groups/overlap");
        Subscribe(overlap, "$share/audit/groups/overlap");

        // A route that did not reach its recipients would pass for a fast one.
        if (Router_PublishToOneSubscriber() != 1 || Router_PublishToAGroup() != 1
            || Router_PublishToASubscriberAndTwoGroups() != 3 || _router.SharedMessagesDropped != 0)
        {
            throw new InvalidOperationException("A publish did not reach its recipients.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// A client's message to a topic with one plain subscriber: the one delivery a group's publish makes too.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken: 1.
    /// </returns>
    [Benchmark(Baseline = true)]
    public int Router_PublishToOneSubscriber() =>
        _router.Publish(new MqttPublish("groups/single"u8, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// A client's message to a topic with a group of <see cref="Members"/> members: one of them, picked by
    /// <see cref="Policy"/>, is sent it.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken: 1.
    /// </returns>
    [Benchmark]
    public int Router_PublishToAGroup() =>
        _router.Publish(new MqttPublish("groups/shared"u8, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// A client's message to a topic one connection holds plainly and through two groups of its own: three copies.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken: 3.
    /// </returns>
    [Benchmark]
    public int Router_PublishToASubscriberAndTwoGroups() =>
        _router.Publish(new MqttPublish("groups/overlap"u8, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// Subscribes a connection, or makes it a member, at QoS 0.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="filter">
    /// The topic or the shared filter.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// The router did not take the subscription.
    /// </exception>
    private void Subscribe(MqttWireConnection connection, string filter)
    {
        if (!_router.Subscribe(connection, filter, MqttQoS.AtMostOnce))
        {
            throw new InvalidOperationException($"The router did not take {filter}.");
        }
    }
}
