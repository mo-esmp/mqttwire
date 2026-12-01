using System.Buffers.Binary;
using System.Collections.Concurrent;
using MqttWire.Server;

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
