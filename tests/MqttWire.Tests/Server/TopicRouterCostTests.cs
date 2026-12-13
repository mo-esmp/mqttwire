using System.Runtime.CompilerServices;
using MqttWire.Server;
using MqttWire.Server.Internal;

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
    /// The most a retained message may cost beyond the bytes of its topic and of its payload: the two arrays that
    /// hold them, the message's object and its entry in the router's table. Measured on 2026-12-01 for a topic of
    /// 14 bytes and a payload of 16: 219 bytes on .NET 11 and 186 to 190 on .NET 10.
    /// </summary>
    private const int MaxOverheadPerRetainedMessage = 256;

    /// <summary>
    /// The most a connection's membership of a group many connections share may cost, in bytes: the connection's
    /// place in the table and its own list of one, and its slot among the group's members. The group itself, made
    /// once, is shared by all of them.
    /// </summary>
    private const int MaxBytesPerMember = 256;

    /// <summary>
    /// The most a connection's membership of a group of its own, on a topic all the groups share, may cost, in bytes:
    /// the membership as above, and the group's place in the table of groups, its object, its whole filter's encoded
    /// name of 22 bytes, its array of one member, and its slot among the topic's subscribers.
    /// </summary>
    private const int MaxBytesPerOwnGroup = 512;

    /// <summary>
    /// Proves that a member of a route is no larger for its Subscription Identifier: a slot is 16 bytes, the
    /// connection, its entry's index and one word of options and identifier.
    /// </summary>
    [Fact]
    public void RouteMember_WithTheSubscriptionIdentifier_Is16Bytes()
    {
        // Arrange
        RouteMember member = new() { Options = new MqttSubscribeOptions(MqttQoS.ExactlyOnce, noLocal: true,
            retainAsPublished: true, subscriptionIdentifier: 268_435_455).SubscriptionWord };

        // Act
        int size = Unsafe.SizeOf<RouteMember>();

        // Assert
        size.ShouldBe(16);
        member.Options.ShouldBe(0xFFFF_FFFEu);
    }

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
    /// Proves that a membership of each of 2,000 connections in one group of shared subscribers costs at most 256
    /// bytes, as a plain subscription to a topic they share does.
    /// </summary>
    [Fact]
    public void Subscribe_TwoThousandConnectionsToOneGroup_CostAtMost256BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerMember; attempt++)
        {
            long perMember = MeasureBytesPerSubscription(static _ => "$share/g/group/1", sharedSubscriptions: true);
            figures.Add(perMember);
            smallest = Math.Min(smallest, perMember);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerMember, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves that a membership of each of 2,000 connections in a group of its own, all on one topic, costs at most
    /// 512 bytes, the group included.
    /// </summary>
    [Fact]
    public void Subscribe_TwoThousandConnectionsEachToAGroupOfItsOwn_CostAtMost512BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerOwnGroup; attempt++)
        {
            long perGroup = MeasureBytesPerSubscription(static i => $"$share/g{i:D6}/group/1", sharedSubscriptions: true);
            figures.Add(perGroup);
            smallest = Math.Min(smallest, perGroup);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerOwnGroup, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves what a retained message costs a router beyond its own bytes: for 2,000 messages, each on a topic of
    /// its own, at most <see cref="MaxOverheadPerRetainedMessage"/> bytes are added to the topic and the payload,
    /// for the two arrays that hold them, the message's object and its entry in the table.
    /// </summary>
    [Fact]
    public void Retain_TwoThousandMessages_CostTheirBytesAndABoundedOverheadEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxOverheadPerRetainedMessage; attempt++)
        {
            long overhead = MeasureOverheadPerRetainedMessage();
            figures.Add(overhead);
            smallest = Math.Min(smallest, overhead);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxOverheadPerRetainedMessage, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Reads the heap, retains <see cref="Count"/> messages on topics of their own, and reads the heap again.
    /// </summary>
    /// <returns>
    /// The bytes the heap grew by for each message, beyond the bytes of its topic and of its payload.
    /// </returns>
    private static long MeasureOverheadPerRetainedMessage()
    {
        const int payloadBytes = 16;
        MqttTopicRouter router = new();
        byte[][] topics = new byte[Count][];
        byte[] payload = new byte[payloadBytes];
        for (int i = 0; i < Count; i++)
        {
            topics[i] = System.Text.Encoding.UTF8.GetBytes($"state/d{i:D6}");
        }

        // One message kept and removed first, so that what is created once is in both readings.
        router.Retain(new MqttPublish("warm/up"u8, payload, MqttQoS.AtMostOnce, retain: true))
            .ShouldBe(MqttRetainResult.Stored);
        router.Retain(new MqttPublish("warm/up"u8, [], MqttQoS.AtMostOnce, retain: true))
            .ShouldBe(MqttRetainResult.Cleared);
        long empty = ReadHeap();
        for (int i = 0; i < Count; i++)
        {
            router.Retain(new MqttPublish(topics[i], payload, MqttQoS.AtMostOnce, retain: true))
                .ShouldBe(MqttRetainResult.Stored);
        }

        long kept = ReadHeap();
        router.RetainedCount.ShouldBe(Count);
        int ownBytes = topics[0].Length + payloadBytes;
        router.RetainedBytes.ShouldBe((long)Count * ownBytes);
        GC.KeepAlive(topics);
        GC.KeepAlive(payload);
        GC.KeepAlive(router);
        return ((kept - empty) / Count) - ownBytes;
    }

    /// <summary>
    /// Connects <see cref="Count"/> connections, reads the heap, subscribes each to one topic and reads the heap
    /// again.
    /// </summary>
    /// <param name="topicOf">
    /// Gives the topic, or the shared filter, the connection with an index subscribes to.
    /// </param>
    /// <param name="sharedSubscriptions">
    /// Whether the router keeps shared subscriptions.
    /// </param>
    /// <returns>
    /// The bytes the heap grew by for each subscription.
    /// </returns>
    private static long MeasureBytesPerSubscription(Func<int, string> topicOf, bool sharedSubscriptions = false)
    {
        ServerHarness harness = ServerHarness.Create();
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new(new MqttTopicRouterOptions { SharedSubscriptions = sharedSubscriptions });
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
    /// Reads the live bytes of the managed heap after full, blocking, compacting collections, as the last of them
    /// found them: the heap's size less its free space. <see cref="GC.GetTotalMemory(bool)"/> counts some of that
    /// free space as allocated, by an amount that differs between runtimes and machines, which made the figures of
    /// .NET 10 on macOS too high to read.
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

        GCMemoryInfo info = GC.GetGCMemoryInfo();
        return info.HeapSizeBytes - info.FragmentedBytes;
    }
}
