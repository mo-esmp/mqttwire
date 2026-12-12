using System.Text;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of a group of shared subscribers while its members change during a publish and while their sessions come and
/// go (the shared subscriptions' design, sections 6 and 7): a message to a group reaches at most one member, a member
/// whose client is away takes it only when no connected member does, and a message a member took stays with it.
/// </summary>
public sealed class TopicRouterSharedSessionTests
{
    /// <summary>
    /// The topic the tests send to, which is the one <see cref="ServerPackets.Delivery(ReadOnlySpan{byte})"/> builds
    /// deliveries for.
    /// </summary>
    private const string Topic = "a/b";

    /// <summary>
    /// A shared filter of <see cref="Topic"/>, for the group "g".
    /// </summary>
    private const string Shared = "$share/g/a/b";

    /// <summary>
    /// The CONNACK of a resumption: Session Present 1, with the server's properties.
    /// </summary>
    private static readonly byte[] s_connAckSessionPresent = Hex.Parse("20 08 01 00 05 21 01 00 29 00");

    /// <summary>
    /// The payload of the messages the tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Proves that a member that leaves its group and joins again while it is being written a message takes that
    /// message once, and that the group goes on taking turns: of the next two messages, each member takes one. Which
    /// takes which is not fixed, since joining again may rebuild the group's array, which moves the slots.
    /// </summary>
    [Fact]
    public void Publish_MemberLeavesAndJoinsAgainWhileItIsWritten_TakesTheMessageOnce()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "m0");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "m1");
        router.Subscribe(first, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        bool left = false;
        bool joinedAgain = false;
        firstLink.Link.Writing = _ =>
        {
            if (!left)
            {
                left = router.Unsubscribe(first, Shared);
                joinedAgain = router.Subscribe(first, Shared, MqttQoS.AtMostOnce);
            }
        };
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act
        int taken = router.Publish(Publish());
        byte[] firstWritten = firstLink.TakeWritten();
        byte[] secondWritten = secondLink.TakeWritten();
        int takenNext = router.Publish(Publish()) + router.Publish(Publish());

        // Assert
        left.ShouldBeTrue();
        joinedAgain.ShouldBeTrue();
        taken.ShouldBe(1);
        firstWritten.ShouldBe(delivery);
        secondWritten.ShouldBeEmpty();
        takenNext.ShouldBe(2);
        firstLink.TakeWritten().ShouldBe(delivery);
        secondLink.TakeWritten().ShouldBe(delivery);
        router.GroupCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that when the only member of a group leaves and joins again while a message is sent to the topic, so
    /// that its group is removed and made anew, that message reaches it at most once: the new group counts from the
    /// next message on, as a plain subscription made during a publish does. A plain subscriber's link does the leaving
    /// and joining when it is written to, before the publish reaches the group.
    /// </summary>
    [Fact]
    public void Publish_LastMemberLeavesAndMakesTheGroupAgainDuringTheFanOut_GetsTheMessageAtMostOnce()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection plainLink, MqttWireConnection plain) = Open(harness, "p1");
        (TestConnection memberLink, MqttWireConnection member) = Open(harness, "m0");
        router.Subscribe(plain, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(member, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        bool left = false;
        bool joinedAgain = false;
        plainLink.Link.Writing = _ =>
        {
            if (!left)
            {
                left = router.Unsubscribe(member, Shared);
                joinedAgain = router.Subscribe(member, Shared, MqttQoS.AtMostOnce);
            }
        };
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act
        int taken = router.Publish(Publish());
        byte[] memberWritten = memberLink.TakeWritten();
        plainLink.TakeWritten().ShouldBe(delivery);
        int takenNext = router.Publish(Publish());

        // Assert
        left.ShouldBeTrue();
        joinedAgain.ShouldBeTrue();
        taken.ShouldBe(1);
        memberWritten.ShouldBeEmpty();
        takenNext.ShouldBe(2);
        memberLink.TakeWritten().ShouldBe(delivery);
        router.GroupCount.ShouldBe(1);
        router.TopicCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a member whose client is away is passed over while a connected member can take the message, and
    /// that when none can, the away member's session parks it and writes it on the link that resumes the session.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_MemberAway_IsTriedOnlyWhenNoConnectedMemberTakesIt()
    {
        // Arrange: the away member joined first, so the turn starts at it.
        ServerHarness harness = CreateHarness();
        MqttTopicRouter router = SharedRouter();
        TestConnection away = ConnectWithSession(harness, "m0");
        MqttWireConnection handle = away.Connection.ShouldNotBeNull();
        (TestConnection connectedLink, MqttWireConnection connected) = Open(harness, "m1");
        router.Subscribe(handle, Shared, MqttQoS.AtLeastOnce).ShouldBeTrue();
        router.Subscribe(connected, Shared, MqttQoS.AtLeastOnce).ShouldBeTrue();
        away.Link.EndFromPeer();
        await away.RunEnded();

        // Act: the connected member takes the first message; once it has ended, the away member takes the second.
        int whileConnected = router.Publish(Publish(MqttQoS.AtLeastOnce));
        byte[] toConnected = connectedLink.TakeWritten();
        connectedLink.Deliver(ServerPackets.PubAck(1));
        connectedLink.Deliver(Hex.Parse("E0 00"));
        await connectedLink.RunEnded();
        int whenOnlyAwayIsLeft = router.Publish(Publish(MqttQoS.AtLeastOnce));
        TestConnection resumed = harness.Accept();
        resumed.Deliver(ConnectFor("m0", cleanStart: false));

        // Assert
        whileConnected.ShouldBe(1);
        toConnected.ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        whenOnlyAwayIsLeft.ShouldBe(1);
        resumed.TakeWritten().ShouldBe(
            [.. s_connAckSessionPresent, .. ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi)]);
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a QoS 1 message a member took and had not acknowledged when its session ended is not sent to
    /// another member of the group: the router keeps nothing of a message it handed over (the design's decision 2,
    /// a known departure from a SHOULD of MQTT 4.8.2).
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_QoS1InFlightWhenTheMembersSessionEnds_IsNotSentToAnotherMember()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        MqttTopicRouter router = SharedRouter();
        TestConnection taker = ConnectWithSession(harness, "m0");
        MqttWireConnection handle = taker.Connection.ShouldNotBeNull();
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "m1");
        TaskCompletionSource sessionEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (closed, _) =>
        {
            router.Remove(closed);
            if (ReferenceEquals(closed, handle))
            {
                sessionEnded.TrySetResult();
            }
        };
        router.Subscribe(handle, Shared, MqttQoS.AtLeastOnce).ShouldBeTrue();
        router.Subscribe(other, Shared, MqttQoS.AtLeastOnce).ShouldBeTrue();

        // Act: the member takes the message, its client goes away without a PUBACK, and its session is ended.
        int taken = router.Publish(Publish(MqttQoS.AtLeastOnce));
        byte[] toTaker = taker.TakeWritten();
        taker.Link.EndFromPeer();
        await taker.RunEnded();
        handle.Close(MqttReasonCode.AdministrativeAction);
        await sessionEnded.Task.Within("OnClosed of the ended session");
        int afterTheEnd = router.Publish(Publish(MqttQoS.AtLeastOnce));

        // Assert
        taken.ShouldBe(1);
        toTaker.ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        otherLink.TakeWritten().ShouldBe(
            ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi),
            "only the message published after the end");
        afterTheEnd.ShouldBe(1);
        router.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a QoS 2 message a member took is finished with that member after its session resumes, and goes to
    /// no other member: before the PUBREC the PUBLISH is sent again with DUP 1, after it the PUBREL (MQTT 4.8.2).
    /// </summary>
    /// <param name="recorded">
    /// Whether the client sent the PUBREC before it went away.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Publish_QoS2MemberResumes_FinishesTheExchangeWithThatMember(bool recorded)
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        MqttTopicRouter router = SharedRouter();
        TestConnection taker = ConnectWithSession(harness, "m0");
        MqttWireConnection handle = taker.Connection.ShouldNotBeNull();
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "m1");
        router.Subscribe(handle, Shared, MqttQoS.ExactlyOnce).ShouldBeTrue();
        router.Subscribe(other, Shared, MqttQoS.ExactlyOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(Publish(MqttQoS.ExactlyOnce));
        byte[] toTaker = taker.TakeWritten();
        if (recorded)
        {
            taker.Deliver(ServerPackets.PubRec(1));
            taker.TakeWritten().ShouldBe(ServerPackets.PubRel(1));
        }

        taker.Link.EndFromPeer();
        await taker.RunEnded();
        TestConnection resumed = harness.Accept();
        resumed.Deliver(ConnectFor("m0", cleanStart: false));

        // Assert
        byte[] delivery = ServerPackets.Delivery(MqttQoS.ExactlyOnce, packetIdentifier: 1, s_hi);
        byte[] dup = ServerPackets.Delivery(MqttQoS.ExactlyOnce, packetIdentifier: 1, s_hi);
        dup[0] |= 0x08;
        taken.ShouldBe(1);
        toTaker.ShouldBe(delivery);
        resumed.TakeWritten().ShouldBe([.. s_connAckSessionPresent, .. recorded ? ServerPackets.PubRel(1) : dup]);
        otherLink.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a message a member refused with a negative PUBACK or PUBREC is discarded and sent to no other
    /// member (MQTT 4.8.2), and that the member holds nothing of it afterwards.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the message and of the grant: 1 for a PUBACK, 2 for a PUBREC.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce)]
    public void Publish_MemberRefusesTheMessage_IsSentToNoOtherMember(MqttQoS qos)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection refuserLink, MqttWireConnection refuser) = Open(harness, "m0");
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "m1");
        router.Subscribe(refuser, Shared, qos).ShouldBeTrue();
        router.Subscribe(other, Shared, qos).ShouldBeTrue();

        // Act: a reason code of 0x95, "packet too large".
        int taken = router.Publish(Publish(qos));
        byte[] toRefuser = refuserLink.TakeWritten();
        refuserLink.Deliver(qos == MqttQoS.AtLeastOnce ? ServerPackets.TooLargePubAck(1) : ServerPackets.TooLargePubRec(1));

        // Assert
        taken.ShouldBe(1);
        toRefuser.ShouldBe(ServerPackets.Delivery(qos, packetIdentifier: 1, s_hi));
        refuserLink.TakeWritten().ShouldBeEmpty();
        otherLink.TakeWritten().ShouldBeEmpty();
        refuser.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Creates a router with shared subscriptions on, round-robin.
    /// </summary>
    /// <returns>
    /// The router.
    /// </returns>
    private static MqttTopicRouter SharedRouter() => new(new MqttTopicRouterOptions { SharedSubscriptions = true });

    /// <summary>
    /// Creates a harness whose server keeps sessions for up to an hour.
    /// </summary>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness CreateHarness() =>
        ServerHarness.Create(static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1));

    /// <summary>
    /// Builds the CONNECT of a client that asks for a session of 60 seconds.
    /// </summary>
    /// <param name="clientId">
    /// The client id, ASCII.
    /// </param>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectFor(string clientId, bool cleanStart) =>
        ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00, properties: [0x11, 0x00, 0x00, 0x00, 0x3C],
            payload: ServerPackets.Field(Encoding.ASCII.GetBytes(clientId)));

    /// <summary>
    /// Connects a client with a new session and takes its CONNACK.
    /// </summary>
    /// <param name="harness">
    /// The harness, whose server keeps sessions.
    /// </param>
    /// <param name="clientId">
    /// The client id, ASCII.
    /// </param>
    /// <returns>
    /// The connection; its server side is the handle of the session.
    /// </returns>
    private static TestConnection ConnectWithSession(ServerHarness harness, string clientId)
    {
        TestConnection connection = harness.Accept();
        connection.Deliver(ConnectFor(clientId, cleanStart: true));
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        return connection;
    }

    /// <summary>
    /// Opens a connected connection without a session.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <returns>
    /// The test's side of the connection, whose link shows what the server wrote, and the server's connection.
    /// </returns>
    private static (TestConnection Link, MqttWireConnection Connection) Open(ServerHarness harness, string clientId)
    {
        TestConnection connection = harness.Connect(clientId);
        return (connection, connection.Connection.ShouldNotBeNull());
    }

    /// <summary>
    /// Builds the message a client published to <see cref="Topic"/> with the payload "hi".
    /// </summary>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <returns>
    /// The message, a view of static data.
    /// </returns>
    private static MqttPublish Publish(MqttQoS qos = MqttQoS.AtMostOnce) => new("a/b"u8, s_hi, qos, retain: false);
}
