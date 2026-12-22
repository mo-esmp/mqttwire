using System.Runtime.CompilerServices;
using Microsoft.Extensions.Time.Testing;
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
    /// The number of topics that wait to be saved in the measurements of the table of unsaved topics.
    /// </summary>
    private const int Waiting = 10_000;

    /// <summary>
    /// The most a message that waits to be saved may cost beyond what it costs without a store, in bytes: its slot
    /// of 32 bytes in an array that grows by doubling.
    /// </summary>
    private const int MaxBytesPerWaitingMessage = 64;

    /// <summary>
    /// The most a removal that waits to be saved may cost beside its topic, in bytes: its slot, and its entry in the
    /// table of removals by topic, each in an array that grows by doubling.
    /// </summary>
    private const int MaxBytesPerWaitingRemoval = 160;

    /// <summary>
    /// The most a backlog that was saved may leave behind, in bytes for each of its topics: nothing but noise, since
    /// the table lets its arrays go once it holds nothing.
    /// </summary>
    private const int MaxBytesLeftPerSavedTopic = 8;

    /// <summary>
    /// The moment the clocks of the measurements start at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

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
    /// Proves what a message that waits to be saved costs: for 10,000 messages behind a save the store holds, at most
    /// <see cref="MaxBytesPerWaitingMessage"/> bytes each beyond what the same retains cost a router without a store.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Unsaved_TenThousandWaitingMessages_CostAtMost64BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerWaitingMessage; attempt++)
        {
            long cost = await MeasureWaitingCostAsync(removals: false);
            figures.Add(cost);
            smallest = Math.Min(smallest, cost);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerWaitingMessage, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves what a removal that waits to be saved costs: for 10,000 saved messages cleared behind a save the store
    /// holds, at most <see cref="MaxBytesPerWaitingRemoval"/> bytes each beyond what the same clears leave in a router
    /// without a store. The topics are the test's own, alive in every reading, so their bytes are in none of the
    /// figures.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Unsaved_TenThousandWaitingRemovals_CostAtMost160BytesEachBesideTheirTopic()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerWaitingRemoval; attempt++)
        {
            long cost = await MeasureWaitingCostAsync(removals: true);
            figures.Add(cost);
            smallest = Math.Min(smallest, cost);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerWaitingRemoval, $"The figures: {string.Join(", ", figures)}");
        smallest.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves that a backlog that was saved gives its memory back: 10,000 saved messages changed behind a held save
    /// and then saved leave the heap where it was before they changed, within
    /// <see cref="MaxBytesLeftPerSavedTopic"/> bytes each.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Unsaved_BacklogSaved_GivesItsMemoryBack()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesLeftPerSavedTopic; attempt++)
        {
            long left = await MeasureLeftBySavedBacklogAsync();
            figures.Add(left);
            smallest = Math.Min(smallest, left);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesLeftPerSavedTopic, $"The figures: {string.Join(", ", figures)}");
    }

    /// <summary>
    /// Retains <see cref="Waiting"/> messages, or clears as many saved ones, in a router whose store holds a save and
    /// in a router without a store, reading the heap before and after each.
    /// </summary>
    /// <param name="removals">
    /// Whether the topics that wait are removals of saved messages, rather than messages.
    /// </param>
    /// <returns>
    /// The bytes the heap grew by for each topic in the router with the store, beyond what it grew by in the other.
    /// </returns>
    private static async Task<long> MeasureWaitingCostAsync(bool removals)
    {
        const int payloadBytes = 16;
        MqttTopicRouterOptions options = new() { MaxRetainedMessages = 2 * Waiting };
        MqttTopic[] topics = MakeTopics();
        byte[] payload = new byte[payloadBytes];
        MqttTopicRouter plain = new(options);
        RecordingStore store = new() { KeepHistory = false };
        MqttTopicRouter stored = await store.LoadedRouterAsync(new FakeTimeProvider(s_start), options);
        if (removals)
        {
            RetainAll(plain, topics, payload);
            RetainAll(stored, topics, payload);
            await store.WhenIdleAsync("the save of the messages");
            stored.UnsavedRetainedChanges.ShouldBe(0);
        }

        IDisposable hold = await HoldASaveAsync(store, stored);
        plain.Retain(MqttTopic.Create("x"), [1], MqttQoS.AtMostOnce);
        byte[] change = removals ? [] : payload;

        long plainBefore = ReadHeap();
        RetainAll(plain, topics, change);
        long plainAfter = ReadHeap();
        RetainAll(stored, topics, change);
        long storedAfter = ReadHeap();

        stored.UnsavedRetainedChanges.ShouldBe(Waiting + 1, "the topics, and X in the held save");
        plain.RetainedCount.ShouldBe(stored.RetainedCount);
        hold.Dispose();
        using CancellationTokenSource limit = new(BoundedWaits.Limit);
        (await stored.StopRetainedAsync(limit.Token).Within("the stop")).ShouldBe(0);
        GC.KeepAlive(topics);
        GC.KeepAlive(plain);
        return ((storedAfter - plainAfter) - (plainAfter - plainBefore)) / Waiting;
    }

    /// <summary>
    /// Saves <see cref="Waiting"/> messages, reads the heap, changes them all behind a held save, lets the saves go,
    /// waits until nothing is unsaved, and reads the heap again.
    /// </summary>
    /// <returns>
    /// The bytes the heap grew by for each topic.
    /// </returns>
    private static async Task<long> MeasureLeftBySavedBacklogAsync()
    {
        MqttTopic[] topics = MakeTopics();
        byte[] first = new byte[16];
        byte[] second = new byte[16];
        second[0] = 1;
        RecordingStore store = new() { KeepHistory = false };
        MqttTopicRouter router = await store.LoadedRouterAsync(new FakeTimeProvider(s_start),
            new MqttTopicRouterOptions { MaxRetainedMessages = 2 * Waiting });
        RetainAll(router, topics, first);
        await store.WhenIdleAsync("the save of the messages");
        IDisposable hold = await HoldASaveAsync(store, router);
        hold.Dispose();
        await store.WhenIdleAsync("the save of X");
        router.UnsavedRetainedChanges.ShouldBe(0);

        long before = ReadHeap();
        hold = await HoldASaveAsync(store, router, payload: 2);
        RetainAll(router, topics, second);
        router.UnsavedRetainedChanges.ShouldBe(Waiting + 1, "the topics, and X in the held save");
        hold.Dispose();
        await store.WhenIdleAsync("the save of the backlog");
        router.UnsavedRetainedChanges.ShouldBe(0);
        long after = ReadHeap();

        GC.KeepAlive(topics);
        GC.KeepAlive(router);
        GC.KeepAlive(store);
        return (after - before) / Waiting;
    }

    /// <summary>
    /// Makes the topics of the measurements of the table of unsaved topics, each of 13 bytes.
    /// </summary>
    /// <returns>
    /// <see cref="Waiting"/> topics.
    /// </returns>
    private static MqttTopic[] MakeTopics()
    {
        MqttTopic[] topics = new MqttTopic[Waiting];
        for (int i = 0; i < Waiting; i++)
        {
            topics[i] = MqttTopic.Create($"state/d{i:D6}");
        }

        return topics;
    }

    /// <summary>
    /// Retains a payload, or clears with an empty one, on every topic.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="topics">
    /// The topics.
    /// </param>
    /// <param name="payload">
    /// The payload; empty to clear.
    /// </param>
    private static void RetainAll(MqttTopicRouter router, MqttTopic[] topics, byte[] payload)
    {
        MqttRetainResult expected = payload.Length == 0 ? MqttRetainResult.Cleared : MqttRetainResult.Stored;
        foreach (MqttTopic topic in topics)
        {
            router.Retain(topic, payload, MqttQoS.AtMostOnce).ShouldBe(expected);
        }
    }

    /// <summary>
    /// Holds the store's saves, and retains on X so that the writer waits in a save of X while the topics that change
    /// after it wait in the table.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="router">
    /// The router, whose writer is idle.
    /// </param>
    /// <param name="payload">
    /// The payload retained on X; it must differ from what X holds.
    /// </param>
    /// <returns>
    /// What lets the saves go.
    /// </returns>
    private static async Task<IDisposable> HoldASaveAsync(RecordingStore store, MqttTopicRouter router,
        byte payload = 1)
    {
        int calls = store.SaveCalls;
        IDisposable hold = store.Hold();
        router.Set("x", payload).ShouldBe(MqttRetainResult.Stored);
        await store.SaveStarted(calls + 1).Within("the save of X");
        return hold;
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
