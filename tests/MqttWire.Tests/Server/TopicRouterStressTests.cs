using System.Buffers.Binary;
using System.Collections.Concurrent;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// The stress test of <see cref="MqttTopicRouter"/>: threads publish to a topic, with no lock, while other threads
/// subscribe, unsubscribe and remove connections of the same topic, so that the topic's array is appended to,
/// tombstoned and rebuilt under the publishers. Real threads start together at a gate; nothing waits in real time
/// for correctness, and every outcome asserted is exact.
/// </summary>
public sealed class TopicRouterStressTests
{
    /// <summary>
    /// The number of threads that publish.
    /// </summary>
    private const int Publishers = 4;

    /// <summary>
    /// The number of messages each of them publishes.
    /// </summary>
    private const int MessagesPerPublisher = 5_000;

    /// <summary>
    /// The number of connections that stay subscribed for the whole test.
    /// </summary>
    private const int StableSubscribers = 3;

    /// <summary>
    /// The number of threads that change subscriptions.
    /// </summary>
    private const int Churners = 2;

    /// <summary>
    /// The number of connections each of those threads subscribes and unsubscribes: enough for the topic's array to
    /// grow past several of its sizes and shrink again.
    /// </summary>
    private const int ConnectionsPerChurner = 12;

    /// <summary>
    /// The length of each message's payload: the publisher's number and the message's sequence number.
    /// </summary>
    private const int PayloadLength = 8;

    /// <summary>
    /// The length of the PUBLISH a subscriber is sent at QoS 0: the fixed header, the topic "a/b" with its length,
    /// the property length and the payload.
    /// </summary>
    private const int PacketLength = 2 + 2 + 3 + 1 + PayloadLength;

    /// <summary>
    /// Proves that a publish with no lock reaches every connection that is subscribed throughout exactly once, in
    /// each publisher's order, while two threads keep changing who else is subscribed; that a connection whose
    /// subscription comes and goes meanwhile gets no message twice; and that, when the threads have stopped, the
    /// table holds exactly the subscriptions each of them left.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_WhileSubscriptionsChange_ReachesEveryStableSubscriberOnceAndInOrder()
    {
        // Arrange: limits that no subscriber of this test passes, however far the publishers get ahead of a drain.
        const int total = Publishers * MessagesPerPublisher;
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingMessages = total;
            options.MaxOutgoingBytes = total * (3 + PayloadLength);
        });
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new();
        TestConnection[] stable = new TestConnection[StableSubscribers];
        for (int i = 0; i < StableSubscribers; i++)
        {
            stable[i] = harness.Connect($"stable{i}");
            router.Subscribe(stable[i].Connection.ShouldNotBeNull(), "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        MqttWireConnection[][] churned = new MqttWireConnection[Churners][];
        List<TestConnection> churnedLinks = [];
        for (int c = 0; c < Churners; c++)
        {
            churned[c] = new MqttWireConnection[ConnectionsPerChurner];
            for (int i = 0; i < ConnectionsPerChurner; i++)
            {
                TestConnection link = harness.Connect($"churn{c}-{i}");
                churnedLinks.Add(link);
                churned[c][i] = link.Connection.ShouldNotBeNull();
            }
        }

        bool[][] subscribedAtTheEnd = new bool[Churners][];
        ConcurrentQueue<Exception> failures = [];
        int ready = 0;
        int publishersDone = 0;
        int taken = 0;
        List<Thread> threads = [];

        for (int p = 0; p < Publishers; p++)
        {
            int publisher = p;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                try
                {
                    Gate.Wait(ref ready, Publishers + Churners);
                    for (int sequence = 0; sequence < MessagesPerPublisher; sequence++)
                    {
                        // A payload of its own for every message: the router references what it is given.
                        byte[] payload = new byte[PayloadLength];
                        BinaryPrimitives.WriteInt32BigEndian(payload, publisher);
                        BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(4), sequence);
                        Interlocked.Add(ref taken, router.Publish(ServerHarness.Topic, payload, MqttQoS.AtMostOnce));
                    }
                }
                finally
                {
                    // Also when a publish threw: the threads that change subscriptions run until every publisher
                    // is done, and must end for the test to report what was thrown.
                    Interlocked.Increment(ref publishersDone);
                }
            })));
        }

        for (int c = 0; c < Churners; c++)
        {
            int churner = c;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                Gate.Wait(ref ready, Publishers + Churners);
                subscribedAtTheEnd[churner] = Churn(router, churned[churner], seed: churner, ref publishersDone);
            })));
        }

        // Act
        foreach (Thread thread in threads)
        {
            thread.Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join(BoundedWaits.Limit).ShouldBeTrue("A thread of the stress test did not end.");
        }

        // Assert
        failures.ShouldBeEmpty();
        taken.ShouldBeGreaterThanOrEqualTo(StableSubscribers * total);
        foreach (TestConnection subscriber in stable)
        {
            await subscriber.WhenSendPathIdleAsync();
            List<int>[] sequences = ReadSequences(subscriber.TakeWritten());
            for (int p = 0; p < Publishers; p++)
            {
                sequences[p].ShouldBe(Enumerable.Range(0, MessagesPerPublisher), $"publisher {p}");
            }

            subscriber.Run.IsCompleted.ShouldBeFalse();
        }

        // A connection that left and joined again got some of the messages, and none of them twice: what it got
        // from each publisher rises strictly.
        foreach (TestConnection link in churnedLinks)
        {
            await link.WhenSendPathIdleAsync();
            List<int>[] sequences = ReadSequences(link.TakeWritten());
            for (int p = 0; p < Publishers; p++)
            {
                for (int i = 1; i < sequences[p].Count; i++)
                {
                    sequences[p][i].ShouldBeGreaterThan(sequences[p][i - 1], $"publisher {p}");
                }
            }
        }

        int left = StableSubscribers;
        for (int c = 0; c < Churners; c++)
        {
            for (int i = 0; i < ConnectionsPerChurner; i++)
            {
                router.IsSubscribed(churned[c][i], "a/b"u8).ShouldBe(subscribedAtTheEnd[c][i], $"churner {c}, connection {i}");
                left += subscribedAtTheEnd[c][i] ? 1 : 0;
            }
        }

        router.CountSubscribers("a/b"u8).ShouldBe(left);
        harness.AssertBounds();
        foreach (MqttWireConnection connection in churned.SelectMany(static connections => connections))
        {
            router.Remove(connection);
        }

        foreach (TestConnection subscriber in stable)
        {
            router.Remove(subscriber.Connection.ShouldNotBeNull()).ShouldBe(1);
        }

        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a publish with no lock to a group of shared subscribers reaches exactly one member with each
    /// message while two threads keep making connections members of the group and taking them out: two members stay
    /// throughout, so every message has a member to take it; across all members each message is written once, each
    /// member gets each publisher's messages in order, nothing is counted as dropped, and when the threads have
    /// stopped the group holds exactly the members each of them left.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_ToAGroupWhileMembersChange_ReachesOneMemberWithEachMessage()
    {
        // Arrange: limits that no member of this test passes, however far the publishers get ahead of a drain.
        const int total = Publishers * MessagesPerPublisher;
        const string group = "$share/g/a/b";
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingMessages = total;
            options.MaxOutgoingBytes = total * (3 + PayloadLength);
        });
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new(new MqttTopicRouterOptions { SharedSubscriptions = true });
        List<TestConnection> links = [];
        for (int i = 0; i < 2; i++)
        {
            links.Add(harness.Connect($"stable{i}"));
            router.Subscribe(links[i].Connection.ShouldNotBeNull(), group, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        TestConnection[][] churnedLinks = Open(harness, "churn", Churners, ConnectionsPerChurner);
        links.AddRange(churnedLinks.SelectMany(static thread => thread));
        bool[][] membersAtTheEnd = new bool[Churners][];
        ConcurrentQueue<Exception> failures = [];
        int ready = 0;
        int publishersDone = 0;
        int taken = 0;
        List<Thread> threads = [];
        for (int p = 0; p < Publishers; p++)
        {
            int publisher = p;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                try
                {
                    Gate.Wait(ref ready, Publishers + Churners);
                    for (int sequence = 0; sequence < MessagesPerPublisher; sequence++)
                    {
                        byte[] payload = new byte[PayloadLength];
                        BinaryPrimitives.WriteInt32BigEndian(payload, publisher);
                        BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(4), sequence);
                        Interlocked.Add(ref taken, router.Publish(ServerHarness.Topic, payload, MqttQoS.AtMostOnce));
                    }
                }
                finally
                {
                    Interlocked.Increment(ref publishersDone);
                }
            })));
        }

        for (int c = 0; c < Churners; c++)
        {
            int churner = c;
            MqttWireConnection[] connections =
                [.. churnedLinks[churner].Select(static link => link.Connection.ShouldNotBeNull())];
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                Gate.Wait(ref ready, Publishers + Churners);
                membersAtTheEnd[churner] = ChurnGroup(router, connections, group, seed: churner, ref publishersDone);
            })));
        }

        // Act
        foreach (Thread thread in threads)
        {
            thread.Start();
        }

        foreach (Thread thread in threads)
        {
            thread.JoinWithin("A thread of the stress test");
        }

        // Assert: every message once across the members, and each member's share of a publisher's in order.
        failures.ShouldBeEmpty();
        taken.ShouldBe(total);
        router.SharedMessagesDropped.ShouldBe(0);
        int[,] copies = new int[Publishers, MessagesPerPublisher];
        foreach (TestConnection link in links)
        {
            await link.WhenSendPathIdleAsync();
            List<int>[] sequences = ReadSequences(link.TakeWritten());
            for (int p = 0; p < Publishers; p++)
            {
                for (int i = 0; i < sequences[p].Count; i++)
                {
                    copies[p, sequences[p][i]]++;
                    if (i > 0)
                    {
                        sequences[p][i].ShouldBeGreaterThan(sequences[p][i - 1], $"publisher {p}");
                    }
                }
            }
        }

        copies.Cast<int>().ShouldAllBe(static count => count == 1);
        int membersLeft = 2 + membersAtTheEnd.Sum(static thread => thread.Count(static member => member));
        int removed = 0;
        foreach (TestConnection link in links)
        {
            removed += router.Remove(link.Connection.ShouldNotBeNull());
        }

        removed.ShouldBe(membersLeft);
        router.GroupCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
        harness.AssertBounds();
    }

    /// <summary>
    /// Proves that a publish never pairs the options of one subscribe with the Subscription Identifier of another:
    /// while one thread publishes with the retain flag, another subscribes one connection again and again, in turn
    /// without Retain As Published and with the identifier 1, and with Retain As Published and the identifier
    /// 268,435,455. Every delivery is one of the two: retain 0 with the identifier 1, or retain 1 with 268,435,455.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_WhileASubscriptionChangesItsOptionsAndIdentifier_EveryDeliveryIsOfOneSubscribe()
    {
        // Arrange
        const int messages = 20_000;
        ServerHarness harness = ServerHarness.Create();
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new();
        TestConnection subscriber = harness.Connect("c1");
        MqttWireConnection connection = subscriber.Connection.ShouldNotBeNull();
        MqttSubscribeOptions plain = new(MqttQoS.AtMostOnce, subscriptionIdentifier: 1);
        MqttSubscribeOptions asPublished = new(MqttQoS.AtMostOnce, retainAsPublished: true,
            subscriptionIdentifier: 268_435_455);
        router.Subscribe(connection, "a/b", plain).ShouldBeTrue();
        ConcurrentQueue<Exception> failures = [];
        int ready = 0;
        int published = 0;
        int flips = 0;
        Thread publisher = new(() => Guard(failures, () =>
        {
            Gate.Wait(ref ready, 2);
            for (int i = 0; i < messages; i++)
            {
                router.Publish(new MqttPublish("a/b"u8, "hi"u8, MqttQoS.AtMostOnce, retain: true)).ShouldBe(1);
                Volatile.Write(ref published, i + 1);
            }
        }));
        Thread subscribing = new(() => Guard(failures, () =>
        {
            Gate.Wait(ref ready, 2);
            while (Volatile.Read(ref published) < messages && failures.IsEmpty)
            {
                router.Subscribe(connection, "a/b", (flips & 1) == 0 ? asPublished : plain).ShouldBeTrue();
                flips++;
            }
        }));

        // Act
        publisher.Start();
        subscribing.Start();
        publisher.Join(BoundedWaits.Limit).ShouldBeTrue("The publishing thread did not end.");
        subscribing.Join(BoundedWaits.Limit).ShouldBeTrue("The subscribing thread did not end.");
        await subscriber.WhenSendPathIdleAsync();
        byte[] written = subscriber.TakeWritten();

        // Assert: 30 0A, the topic, the property length 2 and 0B 01; or 31 0D, the topic, 5 and 0B FF FF FF 7F.
        failures.ShouldBeEmpty();
        byte[] ofThePlain = Hex.Parse("30 0A 00 03 61 2F 62 02 0B 01 68 69");
        byte[] ofTheAsPublished = Hex.Parse("31 0D 00 03 61 2F 62 05 0B FF FF FF 7F 68 69");
        int count = 0;
        int offset = 0;
        while (offset < written.Length)
        {
            byte[] expected = written[offset] == 0x30 ? ofThePlain : ofTheAsPublished;
            (written.Length - offset).ShouldBeGreaterThanOrEqualTo(expected.Length, $"the delivery at {offset}");
            written.AsSpan(offset, expected.Length).SequenceEqual(expected).ShouldBeTrue($"the delivery at {offset}");
            offset += expected.Length;
            count++;
        }

        count.ShouldBe(messages);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
        harness.AssertBounds();
    }

    /// <summary>
    /// Proves that one properties value can be sent by several threads at once with no lock: every publisher sends
    /// its numbered messages with the same <see cref="MqttMessageProperties"/>, and every subscriber is written each
    /// message once, in each publisher's order, with the properties' bytes unaltered.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_OnePropertiesValueFromSeveralThreads_IsWrittenUnalteredToEverySubscriber()
    {
        // Arrange
        const int total = Publishers * MessagesPerPublisher;
        int propertiesLength = ServerPackets.EveryPropertyBytes.Length;
        int packetLength = PacketLength + propertiesLength;
        ServerHarness harness = ServerHarness.Create(options =>
        {
            options.MaxOutgoingMessages = total;
            options.MaxOutgoingBytes = total * (3 + PayloadLength + propertiesLength);
        });
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new();
        MqttMessageProperties properties = ServerPackets.EveryProperty;
        TestConnection[] subscribers = new TestConnection[StableSubscribers];
        for (int i = 0; i < StableSubscribers; i++)
        {
            subscribers[i] = harness.Connect($"stable{i}");
            router.Subscribe(subscribers[i].Connection.ShouldNotBeNull(), "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        ConcurrentQueue<Exception> failures = [];
        int ready = 0;
        int taken = 0;
        List<Thread> threads = [];
        for (int p = 0; p < Publishers; p++)
        {
            int publisher = p;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                Gate.Wait(ref ready, Publishers);
                for (int sequence = 0; sequence < MessagesPerPublisher; sequence++)
                {
                    Interlocked.Add(ref taken, router.Publish(ServerHarness.Topic, Numbered(publisher, sequence),
                        MqttQoS.AtMostOnce, expiresIn: null, properties));
                }
            })));
        }

        // Act
        foreach (Thread thread in threads)
        {
            thread.Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join(BoundedWaits.Limit).ShouldBeTrue("A thread of the stress test did not end.");
        }

        // Assert: each delivery is 30 29, the topic, the properties' length 1B, the 27 bytes, and the payload.
        failures.ShouldBeEmpty();
        taken.ShouldBe(StableSubscribers * total);
        byte[] header = [0x30, (byte)(packetLength - 2), 0x00, 0x03, 0x61, 0x2F, 0x62, (byte)propertiesLength,
            .. ServerPackets.EveryPropertyBytes];
        foreach (TestConnection subscriber in subscribers)
        {
            await subscriber.WhenSendPathIdleAsync();
            byte[] written = subscriber.TakeWritten();
            written.Length.ShouldBe(total * packetLength);
            List<int>[] sequences = new List<int>[Publishers];
            for (int p = 0; p < Publishers; p++)
            {
                sequences[p] = [];
            }

            for (int offset = 0; offset < written.Length; offset += packetLength)
            {
                written.AsSpan(offset, header.Length).SequenceEqual(header).ShouldBeTrue($"the delivery at {offset}");
                ReadOnlySpan<byte> payload = written.AsSpan(offset + header.Length, PayloadLength);
                sequences[BinaryPrimitives.ReadInt32BigEndian(payload)]
                    .Add(BinaryPrimitives.ReadInt32BigEndian(payload[4..]));
            }

            for (int p = 0; p < Publishers; p++)
            {
                sequences[p].ShouldBe(Enumerable.Range(0, MessagesPerPublisher), $"publisher {p}");
            }
        }

        properties.Span.ToArray().ShouldBe(ServerPackets.EveryPropertyBytes);
        harness.AssertBounds();
    }

    /// <summary>
    /// Proves the retained messages under threads: one thread for each of two topics retains and publishes rising
    /// numbers while other threads subscribe connections once, and others again subscribe and unsubscribe theirs.
    /// A connection that subscribed once is handed the topic's retained message before any publish; what a
    /// connection gets as publishes rises strictly; every connection that is subscribed when the publishers stop
    /// holds the last message as its last; and the store ends with the one last message of each topic.
    /// </summary>
    /// <remarks>
    /// One publisher to a topic, since two publishers of one topic have no order between them. The subscribing ends
    /// well before the publishing does, so no subscribe is on its way when the last messages are sent: what is
    /// asserted is exact, and none of it depends on how the threads happen to run.
    /// </remarks>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_WhileConnectionsSubscribe_EveryoneEndsOnTheLastMessage()
    {
        // Arrange
        const int topicCount = 2;
        const int messages = 5_000;
        const int joinersPerThread = 8;
        const int churnedPerThread = 6;
        const int stopSubscribingAt = 3_000;
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingMessages = 4 * topicCount * messages;
            options.MaxOutgoingBytes = 4 * topicCount * messages * (3 + PayloadLength);
        });
        harness.Handler.RecordsCalls = false;
        MqttTopicRouter router = new();
        MqttTopic[] topics = [MqttTopic.Create("t/0"), MqttTopic.Create("t/1")];
        string[] filters = ["t/0", "t/1"];
        for (int t = 0; t < topicCount; t++)
        {
            // The first message of each topic, so that the store holds one before anybody subscribes.
            router.Retain(topics[t], Numbered(t, sequence: 0), MqttQoS.AtMostOnce).ShouldBe(MqttRetainResult.Stored);
        }

        TestConnection[][] joiners = Open(harness, "join", threads: 2, joinersPerThread);
        TestConnection[][] churned = Open(harness, "churn", threads: 2, churnedPerThread);
        bool[][][] subscribedAtTheEnd = new bool[churned.Length][][];
        ConcurrentQueue<Exception> failures = [];
        int ready = 0;
        int published = 0;
        int publishersDone = 0;
        int threadCount = topicCount + joiners.Length + churned.Length;
        List<Thread> threads = [];
        for (int t = 0; t < topicCount; t++)
        {
            int topic = t;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                try
                {
                    Gate.Wait(ref ready, threadCount);
                    for (int sequence = 1; sequence < messages; sequence++)
                    {
                        // Stored first, then sent: the order a host keeps.
                        byte[] payload = Numbered(topic, sequence);
                        router.Retain(topics[topic], payload, MqttQoS.AtMostOnce).ShouldBe(MqttRetainResult.Stored);
                        router.Publish(topics[topic], payload, MqttQoS.AtMostOnce);
                        Interlocked.Increment(ref published);
                    }
                }
                finally
                {
                    // Also when it threw: the other threads wait for the publishers' progress.
                    Interlocked.Increment(ref publishersDone);
                }
            })));
        }

        for (int j = 0; j < joiners.Length; j++)
        {
            int joiner = j;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                Gate.Wait(ref ready, threadCount);
                for (int i = 0; i < joinersPerThread; i++)
                {
                    // One connection after every few hundred publishes, the last long before the publishers stop.
                    WaitForProgress(ref published, (i + 1) * (stopSubscribingAt / joinersPerThread), ref publishersDone,
                        topicCount);
                    MqttWireConnection connection = joiners[joiner][i].Connection.ShouldNotBeNull();
                    foreach (string filter in filters)
                    {
                        router.Subscribe(connection, filter, new MqttSubscribeOptions(MqttQoS.AtMostOnce)).ShouldBeTrue();
                    }
                }
            })));
        }

        for (int c = 0; c < churned.Length; c++)
        {
            int churner = c;
            threads.Add(new Thread(() => Guard(failures, () =>
            {
                Gate.Wait(ref ready, threadCount);
                subscribedAtTheEnd[churner] = ChurnWithOptions(router, churned[churner], filters, seed: churner,
                    ref published, stopSubscribingAt, ref publishersDone, topicCount);
            })));
        }

        // Act
        foreach (Thread thread in threads)
        {
            thread.Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join(BoundedWaits.Limit).ShouldBeTrue("A thread of the stress test did not end.");
        }

        // Assert
        failures.ShouldBeEmpty();
        router.RetainedCount.ShouldBe(topicCount);
        router.RetainedBytes.ShouldBe(topicCount * (3 + PayloadLength));
        foreach (TestConnection link in joiners.SelectMany(static links => links))
        {
            await link.WhenSendPathIdleAsync();
            List<(bool Retained, int Sequence)>[] got = ReadNumbered(link.TakeWritten(), topicCount);
            for (int t = 0; t < topicCount; t++)
            {
                // Sent before the subscription was there: nothing published can have come first.
                got[t][0].Retained.ShouldBeTrue($"topic {t}");
                got[t][^1].Sequence.ShouldBe(messages - 1, $"topic {t}");
                ShouldRiseAsPublished(got[t], $"topic {t}");
            }
        }

        for (int c = 0; c < churned.Length; c++)
        {
            for (int i = 0; i < churnedPerThread; i++)
            {
                await churned[c][i].WhenSendPathIdleAsync();
                List<(bool Retained, int Sequence)>[] got = ReadNumbered(churned[c][i].TakeWritten(), topicCount);
                for (int t = 0; t < topicCount; t++)
                {
                    ShouldRiseAsPublished(got[t], $"churner {c}, connection {i}, topic {t}");
                    if (subscribedAtTheEnd[c][i][t])
                    {
                        got[t][^1].Sequence.ShouldBe(messages - 1, $"churner {c}, connection {i}, topic {t}");
                    }
                }
            }
        }

        harness.AssertBounds();
    }

    /// <summary>
    /// Opens the connections of several threads.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="prefix">
    /// The start of each client id.
    /// </param>
    /// <param name="threads">
    /// The number of threads.
    /// </param>
    /// <param name="perThread">
    /// The number of connections of each thread.
    /// </param>
    /// <returns>
    /// The connections, by thread.
    /// </returns>
    private static TestConnection[][] Open(ServerHarness harness, string prefix, int threads, int perThread)
    {
        TestConnection[][] connections = new TestConnection[threads][];
        for (int t = 0; t < threads; t++)
        {
            connections[t] = new TestConnection[perThread];
            for (int i = 0; i < perThread; i++)
            {
                connections[t][i] = harness.Connect($"{prefix}{t}-{i}");
            }
        }

        return connections;
    }

    /// <summary>
    /// Builds the payload of a numbered message: its topic's index and its sequence number.
    /// </summary>
    /// <param name="topic">
    /// The index of the topic.
    /// </param>
    /// <param name="sequence">
    /// The sequence number.
    /// </param>
    /// <returns>
    /// A new array of <see cref="PayloadLength"/> bytes.
    /// </returns>
    private static byte[] Numbered(int topic, int sequence)
    {
        byte[] payload = new byte[PayloadLength];
        BinaryPrimitives.WriteInt32BigEndian(payload, topic);
        BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(4), sequence);
        return payload;
    }

    /// <summary>
    /// Spins until the publishers have published a number of messages, or have all stopped.
    /// </summary>
    /// <param name="published">
    /// The number of messages published so far, by all publishers together.
    /// </param>
    /// <param name="atLeast">
    /// The number to wait for.
    /// </param>
    /// <param name="publishersDone">
    /// The number of publishers that have stopped.
    /// </param>
    /// <param name="publishers">
    /// The number of publishers.
    /// </param>
    private static void WaitForProgress(ref int published, int atLeast, ref int publishersDone, int publishers)
    {
        SpinWait spin = default;
        while (Volatile.Read(ref published) < atLeast && Volatile.Read(ref publishersDone) < publishers)
        {
            spin.SpinOnce();
        }
    }

    /// <summary>
    /// Subscribes one thread's connections to the publishers' topics, with every Retain Handling in turn, and
    /// unsubscribes them, in a random order, until the publishers have published a number of messages.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="connections">
    /// The connections of this thread; no other thread changes their subscriptions.
    /// </param>
    /// <param name="filters">
    /// The publishers' topics.
    /// </param>
    /// <param name="seed">
    /// The seed of this thread's order.
    /// </param>
    /// <param name="published">
    /// The number of messages published so far.
    /// </param>
    /// <param name="until">
    /// The number of published messages at which this thread stops.
    /// </param>
    /// <param name="publishersDone">
    /// The number of publishers that have stopped.
    /// </param>
    /// <param name="publishers">
    /// The number of publishers.
    /// </param>
    /// <returns>
    /// For each connection and each topic, whether this thread left the connection subscribed to it.
    /// </returns>
    private static bool[][] ChurnWithOptions(MqttTopicRouter router, TestConnection[] connections, string[] filters,
        int seed, ref int published, int until, ref int publishersDone, int publishers)
    {
        Random random = new(seed);
        bool[][] subscribed = new bool[connections.Length][];
        for (int i = 0; i < connections.Length; i++)
        {
            subscribed[i] = new bool[filters.Length];
        }

        while (Volatile.Read(ref published) < until && Volatile.Read(ref publishersDone) < publishers)
        {
            int i = random.Next(connections.Length);
            int t = random.Next(filters.Length);
            MqttWireConnection connection = connections[i].Connection.ShouldNotBeNull();
            int step = random.Next(4);
            if (step == 3)
            {
                router.Unsubscribe(connection, filters[t]).ShouldBe(subscribed[i][t]);
                subscribed[i][t] = false;
                continue;
            }

            // Retain Handling 0, 1 or 2, by the step.
            MqttSubscribeOptions options = new(MqttQoS.AtMostOnce, retainHandling: (MqttRetainHandling)step);
            router.Subscribe(connection, filters[t], options).ShouldBeTrue();
            subscribed[i][t] = true;
        }

        return subscribed;
    }

    /// <summary>
    /// Reads the numbered messages one connection was sent and sorts them by topic, in the order they were written.
    /// </summary>
    /// <param name="written">
    /// Everything the server wrote to the connection: QoS 0 deliveries of <see cref="PacketLength"/> bytes each.
    /// </param>
    /// <param name="topics">
    /// The number of topics.
    /// </param>
    /// <returns>
    /// For each topic, its messages as the connection got them: whether the retain flag was set, which marks a
    /// message from the store, and the sequence number.
    /// </returns>
    private static List<(bool Retained, int Sequence)>[] ReadNumbered(byte[] written, int topics)
    {
        (written.Length % PacketLength).ShouldBe(0);
        List<(bool Retained, int Sequence)>[] got = new List<(bool Retained, int Sequence)>[topics];
        for (int t = 0; t < topics; t++)
        {
            got[t] = [];
        }

        for (int offset = 0; offset < written.Length; offset += PacketLength)
        {
            (written[offset] & 0xFE).ShouldBe(0x30);
            ReadOnlySpan<byte> payload = written.AsSpan(offset + PacketLength - PayloadLength, PayloadLength);
            got[BinaryPrimitives.ReadInt32BigEndian(payload)]
                .Add(((written[offset] & 0x01) != 0, BinaryPrimitives.ReadInt32BigEndian(payload[4..])));
        }

        return got;
    }

    /// <summary>
    /// Asserts that what a connection got of one topic as publishes, the messages without the retain flag, rises
    /// strictly: no publish came twice or out of its publisher's order.
    /// </summary>
    /// <param name="got">
    /// The messages of one topic, in the order they were written.
    /// </param>
    /// <param name="what">
    /// What is named when the assertion fails.
    /// </param>
    private static void ShouldRiseAsPublished(List<(bool Retained, int Sequence)> got, string what)
    {
        int last = -1;
        foreach ((bool retained, int sequence) in got)
        {
            if (retained)
            {
                continue;
            }

            sequence.ShouldBeGreaterThan(last, what);
            last = sequence;
        }
    }

    /// <summary>
    /// Subscribes, unsubscribes and removes one thread's connections in a random order until the publishers are
    /// done: to the publishers' topic, and to a topic of each connection's own, so that a connection's own list
    /// changes as well.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="connections">
    /// The connections of this thread; no other thread changes their subscriptions.
    /// </param>
    /// <param name="seed">
    /// The seed of this thread's order.
    /// </param>
    /// <param name="publishersDone">
    /// The number of publishers that have published everything.
    /// </param>
    /// <returns>
    /// For each connection, whether this thread left it subscribed to the publishers' topic.
    /// </returns>
    private static bool[] Churn(MqttTopicRouter router, MqttWireConnection[] connections, int seed, ref int publishersDone)
    {
        Random random = new(seed);
        bool[] subscribed = new bool[connections.Length];
        while (Volatile.Read(ref publishersDone) < Publishers)
        {
            int i = random.Next(connections.Length);
            switch (random.Next(8))
            {
                case < 4:
                    router.Subscribe(connections[i], "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
                    subscribed[i] = true;
                    break;
                case < 5:
                    router.Subscribe(connections[i], $"own/{seed}/{i}", MqttQoS.AtMostOnce).ShouldBeTrue();
                    break;
                case < 7:
                    router.Unsubscribe(connections[i], "a/b").ShouldBe(subscribed[i]);
                    subscribed[i] = false;
                    break;
                default:
                    router.Remove(connections[i]);
                    subscribed[i] = false;
                    break;
            }
        }

        return subscribed;
    }

    /// <summary>
    /// Makes one thread's connections members of a group and takes them out again, in a random order, until the
    /// publishers are done: joining (also again), leaving, and removing the connection.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="connections">
    /// The connections of this thread; no other thread changes their memberships.
    /// </param>
    /// <param name="group">
    /// The group's shared filter.
    /// </param>
    /// <param name="seed">
    /// The seed of this thread's order.
    /// </param>
    /// <param name="publishersDone">
    /// The number of publishers that have published everything.
    /// </param>
    /// <returns>
    /// For each connection, whether this thread left it a member of the group.
    /// </returns>
    private static bool[] ChurnGroup(MqttTopicRouter router, MqttWireConnection[] connections, string group, int seed,
        ref int publishersDone)
    {
        Random random = new(seed);
        bool[] members = new bool[connections.Length];
        while (Volatile.Read(ref publishersDone) < Publishers)
        {
            int i = random.Next(connections.Length);
            switch (random.Next(8))
            {
                case < 4:
                    router.Subscribe(connections[i], group, MqttQoS.AtMostOnce).ShouldBeTrue();
                    members[i] = true;
                    break;
                case < 7:
                    router.Unsubscribe(connections[i], group).ShouldBe(members[i]);
                    members[i] = false;
                    break;
                default:
                    router.Remove(connections[i]);
                    members[i] = false;
                    break;
            }
        }

        return members;
    }

    /// <summary>
    /// Runs a thread's work and keeps what it throws, so that a failed assertion on another thread fails the test
    /// instead of ending the process.
    /// </summary>
    /// <param name="failures">
    /// Where an exception is kept.
    /// </param>
    /// <param name="work">
    /// The work.
    /// </param>
    private static void Guard(ConcurrentQueue<Exception> failures, Action work)
    {
        try
        {
            work();
        }
#pragma warning disable CA1031 // Whatever a thread of the test throws is reported by the test.
        catch (Exception exception)
#pragma warning restore CA1031
        {
            failures.Enqueue(exception);
        }
    }

    /// <summary>
    /// Reads the deliveries one subscriber was sent and sorts their sequence numbers by publisher, in the order
    /// they were written.
    /// </summary>
    /// <param name="written">
    /// Everything the server wrote to the subscriber: QoS 0 deliveries of <see cref="PacketLength"/> bytes each.
    /// </param>
    /// <returns>
    /// For each publisher, the sequence numbers of its messages as the subscriber got them.
    /// </returns>
    private static List<int>[] ReadSequences(byte[] written)
    {
        (written.Length % PacketLength).ShouldBe(0);
        List<int>[] sequences = new List<int>[Publishers];
        for (int p = 0; p < Publishers; p++)
        {
            sequences[p] = [];
        }

        for (int offset = 0; offset < written.Length; offset += PacketLength)
        {
            written[offset].ShouldBe((byte)0x30);
            ReadOnlySpan<byte> payload = written.AsSpan(offset + PacketLength - PayloadLength, PayloadLength);
            sequences[BinaryPrimitives.ReadInt32BigEndian(payload)].Add(BinaryPrimitives.ReadInt32BigEndian(payload[4..]));
        }

        return sequences;
    }
}
