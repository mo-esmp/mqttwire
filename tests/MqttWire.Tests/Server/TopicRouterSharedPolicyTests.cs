using System.Text;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the policies by which a group of shared subscribers picks the member a message goes to (the shared
/// subscriptions' design, section 6): <see cref="MqttSharedSubscriptionPolicy.Random"/> and
/// <see cref="MqttSharedSubscriptionPolicy.LeastQueued"/>; round-robin, the default, is tested with the router's
/// other shared subscription tests.
/// </summary>
public sealed class TopicRouterSharedPolicyTests
{
    /// <summary>
    /// A shared filter of the topic "a/b", for the group "g".
    /// </summary>
    private const string Shared = "$share/g/a/b";

    /// <summary>
    /// The payload of the messages the tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Proves that the random policy sends each message to the member its generator draws, and that a draw of a
    /// member that left goes on to the next member in the ring: with a seeded generator, every pick is the one a
    /// generator with the same seed predicts.
    /// </summary>
    [Fact]
    public void Publish_RandomPolicy_SendsToTheMemberDrawn()
    {
        // Arrange
        const int messages = 60;
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(Options(MqttSharedSubscriptionPolicy.Random), TimeProvider.System, new Random(44));
        Random predictor = new(44);
        TestConnection[] links = JoinGroup(harness, router, 3);
        router.Unsubscribe(links[1].Connection.ShouldNotBeNull(), Shared).ShouldBeTrue();
        byte[] delivery = ServerPackets.Delivery(s_hi);
        int[] picked = new int[3];

        // Act and assert: the slot of the member that left stays in the ring, empty, so a draw of 1 goes on to 2.
        for (int message = 0; message < messages; message++)
        {
            int drawn = predictor.Next(3);
            int expected = drawn == 1 ? 2 : drawn;
            router.Publish(Publish()).ShouldBe(1, $"message {message}");
            for (int i = 0; i < links.Length; i++)
            {
                links[i].TakeWritten().ShouldBe(i == expected ? delivery : [], $"message {message}, member {i}");
            }

            picked[expected]++;
        }

        picked[0].ShouldBeGreaterThan(0);
        picked[2].ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves that the least queued policy sends a message to the member that holds the fewest bytes for its client:
    /// the first member has two messages held, the second one, and the third none, so the third takes it although
    /// the turn starts at the first.
    /// </summary>
    [Fact]
    public void Publish_LeastQueuedPolicy_SendsToTheMemberHoldingTheFewestBytes()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(Options(MqttSharedSubscriptionPolicy.LeastQueued));
        TestConnection[] links = JoinGroup(harness, router, 3);
        Hold(links[0], messages: 2);
        Hold(links[1], messages: 1);

        // Act
        int taken = router.Publish(Publish());

        // Assert
        taken.ShouldBe(1);
        links[2].TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        links[0].Connection.ShouldNotBeNull().TryGetHeldBytes(out int first).ShouldBeTrue();
        links[1].Connection.ShouldNotBeNull().TryGetHeldBytes(out int second).ShouldBeTrue();
        first.ShouldBeGreaterThan(second);
        second.ShouldBeGreaterThan(0);
        links[0].CompleteHeldWrites();
        links[1].CompleteHeldWrites();
    }

    /// <summary>
    /// Proves that among members that hold equally few bytes the least queued policy takes them in turn: three idle
    /// members take six messages, two each, in the order they joined.
    /// </summary>
    [Fact]
    public void Publish_LeastQueuedPolicyWithEqualMembers_TakesThemInTurn()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(Options(MqttSharedSubscriptionPolicy.LeastQueued));
        TestConnection[] links = JoinGroup(harness, router, 3);
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act and assert
        for (int message = 0; message < 6; message++)
        {
            router.Publish(Publish()).ShouldBe(1, $"message {message}");
            for (int i = 0; i < links.Length; i++)
            {
                links[i].TakeWritten().ShouldBe(i == message % 3 ? delivery : [], $"message {message}, member {i}");
            }
        }
    }

    /// <summary>
    /// Proves that the least queued policy reads what a member's session holds on the link that resumed it: the
    /// member's client came back on a new link whose write is held, with one more delivery waiting, so an idle member
    /// takes the message although the turn starts at the resumed one.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_LeastQueuedPolicyWithAResumedBusyMember_SendsToTheIdleMember()
    {
        // Arrange: the resumed member joined first, so the turn starts at it.
        ServerHarness harness = ServerHarness.Create(static options =>
            options.MaxSessionExpiryInterval = TimeSpan.FromHours(1));
        MqttTopicRouter router = new(Options(MqttSharedSubscriptionPolicy.LeastQueued));
        TestConnection first = harness.Accept();
        first.Deliver(ConnectWithSession(cleanStart: true));
        first.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        TestConnection idle = harness.Connect("m1");
        router.Subscribe(handle, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(idle.Connection.ShouldNotBeNull(), Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        first.Link.EndFromPeer();
        await first.RunEnded();
        TestConnection resumed = harness.Accept();
        resumed.Deliver(ConnectWithSession(cleanStart: false));
        resumed.TakeWritten().ShouldNotBeEmpty();
        Hold(resumed, messages: 2, handle);

        // Act
        int taken = router.Publish(Publish());

        // Assert
        taken.ShouldBe(1);
        idle.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        handle.TryGetHeldBytes(out int held).ShouldBeTrue();
        held.ShouldBeGreaterThan(0);
        resumed.CompleteHeldWrites();
    }

    /// <summary>
    /// Builds the router's options with shared subscriptions on and a policy.
    /// </summary>
    /// <param name="policy">
    /// The policy.
    /// </param>
    /// <returns>
    /// The options.
    /// </returns>
    private static MqttTopicRouterOptions Options(MqttSharedSubscriptionPolicy policy) =>
        new() { SharedSubscriptions = true, SharedSubscriptionPolicy = policy };

    /// <summary>
    /// Holds a connection's writes and sends it messages of its own, so that it holds bytes for its client: the first
    /// is being written, and the others wait behind it.
    /// </summary>
    /// <param name="link">
    /// The test's side of the connection.
    /// </param>
    /// <param name="messages">
    /// The number of messages to send it.
    /// </param>
    /// <param name="handle">
    /// The handle to send through, or <see langword="null"/> for the link's own connection.
    /// </param>
    private static void Hold(TestConnection link, int messages, MqttWireConnection? handle = null)
    {
        MqttWireConnection connection = handle ?? link.Connection.ShouldNotBeNull();
        link.Link.HoldWrites();
        for (int i = 0; i < messages; i++)
        {
            connection.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        }
    }

    /// <summary>
    /// Builds the CONNECT of the client "m0" that asks for a session of 60 seconds.
    /// </summary>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectWithSession(bool cleanStart) =>
        ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00, properties: [0x11, 0x00, 0x00, 0x00, 0x3C],
            payload: ServerPackets.Field(Encoding.ASCII.GetBytes("m0")));

    /// <summary>
    /// Opens connections and makes each a member of <see cref="Shared"/> at QoS 0, in order.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="count">
    /// The number of members.
    /// </param>
    /// <returns>
    /// The test's side of each member's connection, in the order they joined.
    /// </returns>
    private static TestConnection[] JoinGroup(ServerHarness harness, MqttTopicRouter router, int count)
    {
        TestConnection[] links = new TestConnection[count];
        for (int i = 0; i < count; i++)
        {
            links[i] = harness.Connect($"m{i}");
            router.Subscribe(links[i].Connection.ShouldNotBeNull(), Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        return links;
    }

    /// <summary>
    /// Builds the message a client published to "a/b" with the payload "hi", at QoS 0.
    /// </summary>
    /// <returns>
    /// The message, a view of static data.
    /// </returns>
    private static MqttPublish Publish() => new("a/b"u8, s_hi, MqttQoS.AtMostOnce, retain: false);
}
