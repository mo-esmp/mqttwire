using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// Measures what a subscription costs a <see cref="MqttTopicRouter"/> in memory, and proves that a connection that
/// subscribed to nothing costs it nothing (the routing helper's design, "Cost"). The cost is the difference between
/// two readings of the managed heap, with 2,000 connected connections in both: one before they subscribe and one
/// after.
/// </summary>
/// <remarks>
/// The heap is the process's, so the class is in the collection of <see cref="IdleCostTests"/>, whose definition
/// disables parallelization: no other test runs while one of these measures. As there, each reading follows full
/// blocking collections, and the measurement is taken up to <see cref="MaxAttempts"/> times, the smallest figure
/// counting, since noise mostly adds bytes.
/// </remarks>
[Collection(nameof(IdleCostTests))]
public sealed class TopicRouterCostTests
{
    /// <summary>
    /// The number of connections that subscribe.
    /// </summary>
    private const int Count = 2_000;

    /// <summary>
    /// The most times a measurement is taken; it stops at the first figure within its bound.
    /// </summary>
    private const int MaxAttempts = 3;

    /// <summary>
    /// The most a connection's one subscription to a topic many connections share may cost, in bytes: the
    /// connection's place in the table and its own list of one, and its slot among the topic's subscribers.
    /// </summary>
    private const int MaxBytesPerSharedSubscription = 256;

    /// <summary>
    /// The most a connection's one subscription to a topic of its own may cost, in bytes: the above, and the topic's
    /// place in the table, its route, its encoded name of 14 bytes and its array of one subscriber.
    /// </summary>
    private const int MaxBytesPerOwnTopic = 512;

    /// <summary>
    /// Proves that 2,000 connected connections that subscribed to nothing leave the router empty, and that a
    /// subscription of each to one shared topic then costs at most 256 bytes.
    /// </summary>
    [Fact]
    public void Subscribe_TwoThousandConnectionsToOneTopic_CostAtMost256BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerSharedSubscription; attempt++)
        {
            long perSubscription = MeasureBytesPerSubscription(static _ => "group/1");
            figures.Add(perSubscription);
            smallest = Math.Min(smallest, perSubscription);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerSharedSubscription, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves that a subscription of each of 2,000 connections to a topic of its own, as an inbox is, costs at most
    /// 512 bytes, the topic's entry included.
    /// </summary>
    [Fact]
    public void Subscribe_TwoThousandConnectionsEachToItsOwnTopic_CostAtMost512BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerOwnTopic; attempt++)
        {
            long perSubscription = MeasureBytesPerSubscription(static i => $"inbox/c{i:D6}");
            figures.Add(perSubscription);
            smallest = Math.Min(smallest, perSubscription);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerOwnTopic, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Connects <see cref="Count"/> connections, reads the heap, subscribes each to one topic and reads the heap
    /// again.
    /// </summary>
    /// <param name="topicOf">
    /// Gives the topic the connection with an index subscribes to.
    /// </param>
    /// <returns>
    /// The bytes the heap grew by for each subscription.
    /// </returns>
    private static long MeasureBytesPerSubscription(Func<int, string> topicOf)
    {
        ServerHarness harness = ServerHarness.Create();
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new();
        MqttWireConnection[] connections = new MqttWireConnection[Count];
        string[] topics = new string[Count];
        for (int i = 0; i < Count; i++)
        {
            connections[i] = harness.Connect($"c{i}").Connection.ShouldNotBeNull();
            topics[i] = topicOf(i);
        }

        // One subscription made and removed first, so that what is created once is in both readings.
        router.Subscribe(connections[0], "warm/up", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Remove(connections[0]).ShouldBe(1);
        router.ConnectionCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        long connected = ReadHeap();
        for (int i = 0; i < Count; i++)
        {
            router.Subscribe(connections[i], topics[i], MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        long subscribed = ReadHeap();
        router.ConnectionCount.ShouldBe(Count);
        GC.KeepAlive(harness);
        GC.KeepAlive(connections);
        GC.KeepAlive(topics);
        GC.KeepAlive(router);
        return (subscribed - connected) / Count;
    }

    /// <summary>
    /// Reads the live bytes of the managed heap after full, blocking collections.
    /// </summary>
    /// <returns>
    /// The bytes that are live.
    /// </returns>
    private static long ReadHeap()
    {
        for (int i = 0; i < 3; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
        }

        return GC.GetTotalMemory(forceFullCollection: true);
    }
}
