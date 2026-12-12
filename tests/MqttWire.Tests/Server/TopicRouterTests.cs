using System.Text;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttTopicRouter"/> (the routing helper's design): which filters it keeps, what a publish
/// reaches and at which QoS, and that its table stays right while subscriptions are added and removed in any order.
/// The connections are real ones of a server over in-memory links, so what the router sends is read from each
/// connection's link.
/// </summary>
public sealed class TopicRouterTests
{
    /// <summary>
    /// The topic most tests subscribe to, which is the one <see cref="ServerPackets.Delivery(ReadOnlySpan{byte})"/>
    /// builds deliveries for.
    /// </summary>
    private const string Topic = "a/b";

    /// <summary>
    /// The payload of the messages the tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Proves that a subscription to an exact topic is kept: the subscriber is counted, found by
    /// <see cref="MqttTopicRouter.IsSubscribed"/>, and gets a message published to the topic.
    /// </summary>
    [Fact]
    public void Subscribe_ExactTopic_IsKeptAndReceives()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        subscribed.ShouldBeTrue();
        taken.ShouldBe(1);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
        router.IsSubscribed(connection, "a/b"u8).ShouldBeTrue();
        router.IsSubscribed(connection, "a/c"u8).ShouldBeFalse();
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that a filter that is not an exact topic a message can be sent to is not added and changes nothing: a
    /// wildcard, a shared subscription and an empty filter.
    /// </summary>
    /// <param name="topicFilter">
    /// The filter.
    /// </param>
    [Theory]
    [InlineData("#")]
    [InlineData("+")]
    [InlineData("a/+")]
    [InlineData("a/#")]
    [InlineData("+/b")]
    [InlineData("a+")]
    [InlineData("$share/group/a/b")]
    [InlineData("$share/group/a/+")]
    [InlineData("")]
    public void Subscribe_NotAnExactTopic_ReturnsFalseAndAddsNothing(string topicFilter)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, topicFilter, MqttQoS.AtLeastOnce);
        bool unsubscribed = router.Unsubscribe(connection, topicFilter);

        // Assert
        subscribed.ShouldBeFalse();
        unsubscribed.ShouldBeFalse();
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a filter no MQTT string can carry is not added and throws nothing: U+0000 and an unpaired
    /// surrogate, which <see cref="MqttTopic.Create(string)"/> refuses with an exception.
    /// </summary>
    [Fact]
    public void Subscribe_FilterNoPacketCanCarry_ReturnsFalse()
    {
        // Arrange: built here, since an attribute cannot hold an unpaired surrogate.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection connection) = Open(harness, "c1");
        string withNull = string.Concat("a", new string((char)0, 1), "b");
        string unpaired = string.Concat("a", new string((char)0xD800, 1));

        // Act
        bool nullAdded = router.Subscribe(connection, withNull, MqttQoS.AtMostOnce);
        bool unpairedAdded = router.Subscribe(connection, unpaired, MqttQoS.AtMostOnce);

        // Assert
        nullAdded.ShouldBeFalse();
        unpairedAdded.ShouldBeFalse();
        Should.Throw<ArgumentException>(() => MqttTopic.Create(withNull));
        Should.Throw<ArgumentException>(() => MqttTopic.Create(unpaired));
        router.TopicCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the router keeps exactly the topics <see cref="MqttTopic.Create(string)"/> accepts: a topic of
    /// 65,526 UTF-8 bytes is kept and one of 65,527 is not, in characters of one, two and three bytes, so the limit
    /// is counted in bytes and the buffer the filter is encoded into is large enough for each.
    /// </summary>
    /// <param name="character">
    /// The character the topic is made of.
    /// </param>
    /// <param name="bytesPerCharacter">
    /// The number of UTF-8 bytes of that character.
    /// </param>
    [Theory]
    [InlineData('a', 1)]
    [InlineData('é', 2)]
    [InlineData('日', 3)]
    public void Subscribe_TopicAtTheLengthLimit_IsKeptAndOneByteMoreIsNot(char character, int bytesPerCharacter)
    {
        // Arrange: the longest topic that fits, padded with one-byte characters to the exact limit.
        const int limit = 65_526;
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection connection) = Open(harness, "c1");
        string longest = new string(character, limit / bytesPerCharacter) + new string('x', limit % bytesPerCharacter);
        string tooLong = longest + "x";

        // Act
        bool kept = router.Subscribe(connection, longest, MqttQoS.AtMostOnce);
        bool refused = router.Subscribe(connection, tooLong, MqttQoS.AtMostOnce);

        // Assert
        Encoding.UTF8.GetByteCount(longest).ShouldBe(limit);
        kept.ShouldBeTrue();
        refused.ShouldBeFalse();
        Should.NotThrow(() => MqttTopic.Create(longest));
        Should.Throw<ArgumentException>(() => MqttTopic.Create(tooLong));
        router.CountSubscribers(Encoding.UTF8.GetBytes(longest)).ShouldBe(1);
        router.Unsubscribe(connection, longest).ShouldBeTrue();
        router.TopicCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a topic is matched by its UTF-8 bytes: a subscription made with a string of non-ASCII characters
    /// gets a message whose topic is those characters' bytes, and a topic that differs in case does not match.
    /// </summary>
    [Fact]
    public void Publish_NonAsciiTopic_MatchesByItsUtf8Bytes()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] topic = "größe/日本/😀"u8.ToArray();
        router.Subscribe(connection, "größe/日本/😀", MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(new MqttPublish(topic, s_hi, MqttQoS.AtMostOnce, retain: false));
        int other = router.Publish(new MqttPublish("GRÖSSE/日本/😀"u8, s_hi, MqttQoS.AtMostOnce, retain: false));

        // Assert
        taken.ShouldBe(1);
        other.ShouldBe(0);
        link.TakeWritten().ShouldBe(
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, topic, packetIdentifier: 0, properties: [], s_hi));
    }

    /// <summary>
    /// Proves that a message goes to a subscriber at the lower of the message's QoS and the QoS granted: a QoS 2
    /// publish reaches a subscriber granted QoS 0 at QoS 0 and one granted QoS 1 at QoS 1, and a QoS 0 publish
    /// reaches both at QoS 0.
    /// </summary>
    [Fact]
    public void Publish_LowerOfThePublishAndTheGrant_IsTheQoSUsed()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection atMostOnce, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection atLeastOnce, MqttWireConnection second) = Open(harness, "c2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtLeastOnce).ShouldBeTrue();

        // Act
        int high = router.Publish(Publish(MqttQoS.ExactlyOnce));
        byte[] firstHigh = atMostOnce.TakeWritten();
        byte[] secondHigh = atLeastOnce.TakeWritten();
        int low = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        high.ShouldBe(2);
        low.ShouldBe(2);
        firstHigh.ShouldBe(ServerPackets.Delivery(s_hi));
        secondHigh.ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        atMostOnce.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        atLeastOnce.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that subscribing again to the same topic replaces the QoS and adds no second subscription: the
    /// subscriber is counted once and gets one copy, at the new QoS.
    /// </summary>
    [Fact]
    public void Subscribe_SameTopicAgain_ReplacesTheQoS()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        bool again = router.Subscribe(connection, Topic, MqttQoS.AtLeastOnce);
        int taken = router.Publish(Publish(MqttQoS.AtLeastOnce));

        // Assert
        again.ShouldBeTrue();
        taken.ShouldBe(1);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
    }

    /// <summary>
    /// Proves that every subscriber is written the Subscription Identifier of its own subscription, and one that
    /// subscribed without an identifier none, for a client's message and for a message of the host's.
    /// </summary>
    [Fact]
    public void Publish_SubscriptionsWithIdentifiers_EachSubscriberIsWrittenItsOwn()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        (TestConnection thirdLink, MqttWireConnection third) = Open(harness, "c3");
        router.Subscribe(first, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7))
            .ShouldBeTrue();
        router.Subscribe(second, Topic, new MqttSubscribeOptions(MqttQoS.AtLeastOnce, subscriptionIdentifier: 128))
            .ShouldBeTrue();
        router.Subscribe(third, Topic, new MqttSubscribeOptions(MqttQoS.AtLeastOnce)).ShouldBeTrue();

        // Act
        int fromAClient = router.Publish(Publish(MqttQoS.AtLeastOnce));
        int fromTheHost = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);

        // Assert
        fromAClient.ShouldBe(3);
        fromTheHost.ShouldBe(3);
        byte[] seven = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], s_hi);
        firstLink.TakeWritten().ShouldBe([.. seven, .. seven]);
        secondLink.TakeWritten().ShouldBe(
        [
            .. ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, 1, [0x0B, 0x80, 0x01], s_hi),
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x80, 0x01], s_hi),
        ]);
        thirdLink.TakeWritten().ShouldBe(
            [.. ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi), .. ServerPackets.Delivery(s_hi)]);
    }

    /// <summary>
    /// Proves that subscribing again to the same topic replaces the Subscription Identifier, that subscribing again
    /// without one clears it (MQTT 5, 3.8.4), and that the overload with a QoS alone clears it too: the next
    /// message carries what the last subscribe gave, and the subscriber is counted once.
    /// </summary>
    [Fact]
    public void Subscribe_SameTopicAgain_ReplacesOrClearsTheIdentifier()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7));
        router.Publish(Publish(MqttQoS.AtMostOnce));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 9));
        router.Publish(Publish(MqttQoS.AtMostOnce));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        router.Publish(Publish(MqttQoS.AtMostOnce));
        router.Subscribe(connection, Topic,
            new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 268_435_455));
        router.Publish(Publish(MqttQoS.AtMostOnce));
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);
        router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], s_hi),
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x09], s_hi),
            .. ServerPackets.Delivery(s_hi),
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0xFF, 0xFF, 0xFF, 0x7F], s_hi),
            .. ServerPackets.Delivery(s_hi),
        ]);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
    }

    /// <summary>
    /// Proves that options whose QoS the host lowered with <see cref="MqttSubscribeOptions.WithQoS"/> keep their
    /// Subscription Identifier in the router: the subscriber is sent at the lowered QoS, with the identifier.
    /// </summary>
    [Fact]
    public void Subscribe_OptionsLoweredWithWithQoS_KeepTheIdentifier()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        MqttSubscribeOptions asked = new(MqttQoS.ExactlyOnce, noLocal: true, subscriptionIdentifier: 7);

        // Act
        bool subscribed = router.Subscribe(connection, Topic, asked.WithQoS(MqttQoS.AtMostOnce));
        int taken = router.Publish(Publish(MqttQoS.ExactlyOnce));

        // Assert
        subscribed.ShouldBeTrue();
        taken.ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], s_hi));
    }

    /// <summary>
    /// Proves where the Subscription Identifier of a subscription lies in a client's publish that the router sends
    /// on with its lifetime and its properties: behind the Message Expiry Interval and before the properties, which
    /// are the publish's own, unaltered, and shared with a subscriber that has no identifier.
    /// </summary>
    [Fact]
    public void PublishFrom_PublishWithPropertiesToASubscriptionWithAnIdentifier_WritesItBetweenTheLifetimeAndThem()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection publisher) = Open(harness, "c0");
        (TestConnection identifiedLink, MqttWireConnection identified) = Open(harness, "c1");
        (TestConnection plainLink, MqttWireConnection plain) = Open(harness, "c2");
        router.Subscribe(identified, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7))
            .ShouldBeTrue();
        router.Subscribe(plain, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x3C, .. ServerPackets.EveryPropertyBytes], "hi"u8);

        // Act
        int taken = router.PublishFrom(publisher, Decode(packet));

        // Assert: 34 bytes of properties with the identifier's 2, and 32 without.
        taken.ShouldBe(2);
        identifiedLink.TakeWritten().ShouldBe(
        [
            .. Hex.Parse("30 2A 00 03 61 2F 62 22 02 00 00 00 3C 0B 07"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69,
        ]);
        plainLink.TakeWritten().ShouldBe(
        [
            .. Hex.Parse("30 28 00 03 61 2F 62 20 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69,
        ]);
    }

    /// <summary>
    /// Proves that the connection named as the exception does not get the message although it is subscribed, and
    /// is not counted, while the other subscribers get it.
    /// </summary>
    [Fact]
    public void Publish_ExceptTheSender_SkipsOnlyThatConnection()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection senderLink, MqttWireConnection sender) = Open(harness, "c1");
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "c2");
        router.Subscribe(sender, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(other, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce), except: sender);

        // Assert
        taken.ShouldBe(1);
        senderLink.TakeWritten().ShouldBeEmpty();
        otherLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that a publish to a topic nobody is subscribed to reaches nobody and reports 0, in both forms of
    /// <c>Publish</c>.
    /// </summary>
    [Fact]
    public void Publish_NobodySubscribed_ReturnsZero()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, "a/c", MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int fromClient = router.Publish(Publish(MqttQoS.AtMostOnce));
        int fromHost = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);

        // Assert
        fromClient.ShouldBe(0);
        fromHost.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a message of the host's own goes to the topic's subscribers with the payload it was given, at the
    /// lower of its QoS and each grant, and skips the connection named as the exception.
    /// </summary>
    [Fact]
    public void Publish_HostMessage_ReachesTheSubscribers()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        (TestConnection thirdLink, MqttWireConnection third) = Open(harness, "c3");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.ExactlyOnce).ShouldBeTrue();
        router.Subscribe(third, Topic, MqttQoS.ExactlyOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce, except: third);

        // Assert
        taken.ShouldBe(2);
        firstLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        secondLink.TakeWritten().ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        thirdLink.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that every subscriber of a client's publish is written its properties unaltered, user properties in
    /// their order, behind its lifetime and without its Topic Alias: from the router's one copy, which still holds
    /// them after the buffer the publish was read from is overwritten while both deliveries wait.
    /// </summary>
    [Fact]
    public void PublishFrom_PublishWithProperties_EverySubscriberIsWrittenThemUnaltered()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection publisher) = Open(harness, "c0");
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] userPropertyKw = Hex.Parse("26 00 01 6B 00 01 77");
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x3C, 0x23, 0x00, 0x01, .. ServerPackets.EveryPropertyBytes, .. userPropertyKw],
            "hi"u8);
        firstLink.Link.HoldWrites();
        secondLink.Link.HoldWrites();
        first.TrySend(ServerHarness.Topic, "yo"u8.ToArray(), MqttQoS.AtMostOnce);
        second.TrySend(ServerHarness.Topic, "yo"u8.ToArray(), MqttQoS.AtMostOnce);

        // Act
        int taken = router.PublishFrom(publisher, Decode(packet));
        Array.Fill(packet, (byte)0xEE);
        firstLink.CompleteHeldWrites();
        secondLink.CompleteHeldWrites();

        // Assert: 39 bytes of properties, the lifetime's 5 and the 34 sent on.
        byte[] expected =
        [
            .. ServerPackets.Delivery("yo"u8),
            .. Hex.Parse("30 2F 00 03 61 2F 62 27 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes,
            .. userPropertyKw, 0x68, 0x69,
        ];
        taken.ShouldBe(2);
        firstLink.TakeWritten().ShouldBe(expected);
        secondLink.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that the router writes to each subscriber what is left of a publish's lifetime when the delivery is
    /// written, and drops one that waits past it: of 5 seconds, the first subscriber is written 3 after 2 have gone
    /// by, and the second, whose write is held 5 seconds, is not written the message and counts it no more.
    /// </summary>
    [Fact]
    public void Publish_DeliveriesThatWait_AreWrittenWhatIsLeftOfTheLifetimeOrDropped()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x05, .. ServerPackets.EveryPropertyBytes], "hi"u8);
        firstLink.Link.HoldWrites();
        secondLink.Link.HoldWrites();
        first.TrySend(ServerHarness.Topic, "yo"u8.ToArray(), MqttQoS.AtMostOnce);
        second.TrySend(ServerHarness.Topic, "yo"u8.ToArray(), MqttQoS.AtMostOnce);

        // Act
        int taken = router.Publish(Decode(packet));
        harness.Time.Advance(TimeSpan.FromSeconds(2));
        firstLink.CompleteHeldWrites();
        harness.Time.Advance(TimeSpan.FromSeconds(3));
        secondLink.CompleteHeldWrites();

        // Assert: the Message Expiry Interval of 3 seconds.
        taken.ShouldBe(2);
        firstLink.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery("yo"u8), .. Hex.Parse("30 28 00 03 61 2F 62 20 02 00 00 00 03"),
            .. ServerPackets.EveryPropertyBytes, 0x68, 0x69,
        ]);
        secondLink.TakeWritten().ShouldBe(ServerPackets.Delivery("yo"u8));
        second.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that the members of a route share one deadline: the router takes the end of a publish's lifetime once,
    /// when it starts sending, and stops when it has passed. Of two subscribers and a lifetime of 5 seconds, the
    /// first is written all 5; the clock moves 6 seconds while that write is made, and the second is sent nothing,
    /// where it would otherwise have been given a lifetime of its own.
    /// </summary>
    [Fact]
    public void Publish_LifetimePassesDuringAnEarlierWrite_LaterSubscribersAreNotSentIt()
    {
        // Arrange: the router's clock and the server's are one clock, as a host's are.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), harness.Time);
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x05], "hi"u8);
        firstLink.Link.Writing = _ => harness.Time.Advance(TimeSpan.FromSeconds(6));

        // Act
        int taken = router.Publish(Decode(packet));

        // Assert
        taken.ShouldBe(1);
        firstLink.TakeWritten().ShouldBe(Hex.Parse("30 0D 00 03 61 2F 62 05 02 00 00 00 05 68 69"));
        secondLink.TakeWritten().ShouldBeEmpty();
        second.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a message whose lifetime is 0 has expired already and is sent to nobody: a publish with a Message
    /// Expiry Interval of 0, through <c>Publish</c> and <c>PublishFrom</c>, and a message of the host's own with a
    /// lifetime of zero or less. Each returns 0.
    /// </summary>
    [Fact]
    public void Publish_LifetimeOfZero_IsSentToNobody()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x00, .. ServerPackets.EveryPropertyBytes], "hi"u8);

        // Act
        int published = router.Publish(Decode(packet));
        int publishedFrom = router.PublishFrom(connection, Decode(packet));
        int zero = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, TimeSpan.Zero,
            ServerPackets.EveryProperty);
        int negative = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(-1),
            properties: default);

        // Assert
        published.ShouldBe(0);
        publishedFrom.ShouldBe(0);
        zero.ShouldBe(0);
        negative.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
        connection.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves the overload of <c>Publish</c> for a message of the host's own with a lifetime and properties: each
    /// subscriber is written both at the lower of the QoS and its grant, the connection named as the exception is
    /// skipped, no lifetime and the default properties write what the overload without them writes, and the caller's
    /// bugs throw.
    /// </summary>
    [Fact]
    public void Publish_HostMessageWithLifetimeAndProperties_ReachesTheSubscribers()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        (TestConnection thirdLink, MqttWireConnection third) = Open(harness, "c3");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.ExactlyOnce).ShouldBeTrue();
        router.Subscribe(third, Topic, MqttQoS.ExactlyOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce, TimeSpan.FromSeconds(60),
            ServerPackets.EveryProperty, except: third);
        byte[] firstWritten = firstLink.TakeWritten();
        byte[] secondWritten = secondLink.TakeWritten();
        int plain = router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, expiresIn: null,
            properties: default);

        // Assert
        taken.ShouldBe(2);
        firstWritten.ShouldBe(
        [
            .. Hex.Parse("30 28 00 03 61 2F 62 20 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69,
        ]);
        secondWritten.ShouldBe(
        [
            .. Hex.Parse("32 2A 00 03 61 2F 62 00 01 20 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes,
            0x68, 0x69,
        ]);
        thirdLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        plain.ShouldBe(3);
        firstLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        Should.Throw<ArgumentException>(() => router.Publish(default, s_hi, MqttQoS.AtMostOnce, expiresIn: null,
            ServerPackets.EveryProperty));
        Should.Throw<ArgumentException>(() => router.Publish(ServerHarness.Topic, s_hi, (MqttQoS)3, expiresIn: null,
            ServerPackets.EveryProperty));
    }

    /// <summary>
    /// Proves that the caller's bugs throw and change nothing: a null connection or filter, a QoS that is not 0, 1
    /// or 2, and the default topic.
    /// </summary>
    [Fact]
    public void Members_CallersBugs_Throw()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection connection) = Open(harness, "c1");
        const MqttQoS invalid = (MqttQoS)3;

        // Act and assert: every null below is deliberate, the caller's bug that is under test.
        Should.Throw<ArgumentNullException>(() => router.Subscribe(null!, Topic, MqttQoS.AtMostOnce));
        Should.Throw<ArgumentNullException>(() => router.Subscribe(connection, null!, MqttQoS.AtMostOnce));
        Should.Throw<ArgumentOutOfRangeException>(() => router.Subscribe(connection, Topic, invalid));
        Should.Throw<ArgumentNullException>(() => router.Unsubscribe(null!, Topic));
        Should.Throw<ArgumentNullException>(() => router.Unsubscribe(connection, null!));
        Should.Throw<ArgumentNullException>(() => router.Remove(null!));
        Should.Throw<ArgumentNullException>(() => router.IsSubscribed(null!, "a/b"u8));
        Should.Throw<ArgumentException>(() => router.Publish(default, s_hi, MqttQoS.AtMostOnce));
        Should.Throw<ArgumentException>(() => router.Publish(ServerHarness.Topic, s_hi, invalid));
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that unsubscribing removes the subscription and nothing else: the connection keeps its other
    /// subscription, the topic's other subscriber keeps getting messages, a second unsubscribe reports that there
    /// was nothing to remove, and a topic and a connection with nothing left leave the table.
    /// </summary>
    [Fact]
    public void Unsubscribe_OneSubscription_RemovesOnlyThat()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(first, "a/c", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        bool removed = router.Unsubscribe(first, Topic);
        bool removedAgain = router.Unsubscribe(first, Topic);
        bool neverThere = router.Unsubscribe(second, "a/c");
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        removed.ShouldBeTrue();
        removedAgain.ShouldBeFalse();
        neverThere.ShouldBeFalse();
        taken.ShouldBe(1);
        firstLink.TakeWritten().ShouldBeEmpty();
        secondLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        router.IsSubscribed(first, "a/b"u8).ShouldBeFalse();
        router.IsSubscribed(first, "a/c"u8).ShouldBeTrue();
        router.TopicCount.ShouldBe(2);
        router.Unsubscribe(first, "a/c").ShouldBeTrue();
        router.Unsubscribe(second, Topic).ShouldBeTrue();
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that removing a connection removes every subscription it has and reports how many, leaves the other
    /// subscribers of the same topics in place, and reports 0 for a connection that has none.
    /// </summary>
    [Fact]
    public void Remove_Connection_RemovesEverySubscriptionOfIt()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection goneLink, MqttWireConnection gone) = Open(harness, "c1");
        (TestConnection staysLink, MqttWireConnection stays) = Open(harness, "c2");
        string[] topics = ["a/b", "a/c", "a/d", "a/e", "a/f"];
        foreach (string topic in topics)
        {
            router.Subscribe(gone, topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        router.Subscribe(stays, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int removed = router.Remove(gone);
        int removedAgain = router.Remove(gone);
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        removed.ShouldBe(topics.Length);
        removedAgain.ShouldBe(0);
        taken.ShouldBe(1);
        goneLink.TakeWritten().ShouldBeEmpty();
        staysLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        router.TopicCount.ShouldBe(1);
        router.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a subscription is not added for a connection that has ended, so that a host that subscribes
    /// from another thread after <c>OnClosed</c> has removed the connection leaves nothing behind that would never
    /// be removed.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Subscribe_ConnectionThatEnded_ReturnsFalseAndAddsNothing()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        harness.Handler.Closed = (closed, _) => router.Remove(closed);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act: a DISCONNECT with the reason code "normal disconnection".
        link.Deliver(Hex.Parse("E0 00"));
        await link.RunEnded();
        bool subscribed = router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        subscribed.ShouldBeFalse();
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a subscriber that has ended and was not removed yet is skipped and not counted, and that the
    /// subscribers after it still get the message.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_SubscriberThatEnded_IsSkippedAndTheOthersReceive()
    {
        // Arrange: the host of this test never calls Remove, so the ended connection is still in the table.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection endedLink, MqttWireConnection ended) = Open(harness, "c1");
        (TestConnection openLink, MqttWireConnection open) = Open(harness, "c2");
        router.Subscribe(ended, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(open, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        endedLink.Deliver(Hex.Parse("E0 00"));
        await endedLink.RunEnded();

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        taken.ShouldBe(1);
        router.CountSubscribers("a/b"u8).ShouldBe(2);
        openLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that a subscriber that leaves and joins again while a message is being sent to the topic's
    /// subscribers gets that message once: the subscription it makes during the fan-out is not part of it. The
    /// second subscriber's link does the leaving and joining for the first when it is written to, so it happens
    /// between two sends of the one publish. With three subscribers the new subscription takes an unused slot of
    /// the array the publish is walking; with four the array is full and a new one is made.
    /// </summary>
    /// <param name="subscribers">
    /// The number of subscribers.
    /// </param>
    [Theory]
    [InlineData(3)]
    [InlineData(4)]
    public void Publish_SubscriberLeavesAndJoinsAgainDuringTheFanOut_GetsTheMessageOnce(int subscribers)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        List<(TestConnection Link, MqttWireConnection Connection)> all = [];
        for (int i = 0; i < subscribers; i++)
        {
            all.Add(Open(harness, $"c{i}"));
            router.Subscribe(all[i].Connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        MqttWireConnection first = all[0].Connection;
        bool left = false;
        bool joinedAgain = false;
        all[1].Link.Link.Writing = _ =>
        {
            if (!left)
            {
                left = router.Unsubscribe(first, Topic);
                joinedAgain = router.Subscribe(first, Topic, MqttQoS.AtMostOnce);
            }
        };
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));
        byte[][] written = [.. all.Select(static subscriber => subscriber.Link.TakeWritten())];
        int takenNext = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        left.ShouldBeTrue();
        joinedAgain.ShouldBeTrue();
        taken.ShouldBe(subscribers);
        for (int i = 0; i < subscribers; i++)
        {
            written[i].ShouldBe(delivery, $"subscriber {i}");
        }

        // The subscription made during the fan-out counts from the next message on.
        router.CountSubscribers("a/b"u8).ShouldBe(subscribers);
        takenNext.ShouldBe(subscribers);
        foreach ((TestConnection link, _) in all)
        {
            link.TakeWritten().ShouldBe(delivery);
        }
    }

    /// <summary>
    /// Proves that a topic's subscribers stay right while their array grows and shrinks: 200 connections subscribe,
    /// all get a message; 190 of them leave, from the middle outwards, and only the 10 that are left get the next
    /// one; and when 50 come back, the 60 subscribers each get one copy.
    /// </summary>
    [Fact]
    public void Publish_SubscribersJoinAndLeaveOneTopic_ReachesExactlyThoseSubscribed()
    {
        // Arrange
        const int count = 200;
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        List<(TestConnection Link, MqttWireConnection Connection)> all = [];
        for (int i = 0; i < count; i++)
        {
            all.Add(Open(harness, $"c{i}"));
            router.Subscribe(all[i].Connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act and assert: everybody.
        router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(count);
        foreach ((TestConnection link, _) in all)
        {
            link.TakeWritten().ShouldBe(delivery);
        }

        // Act and assert: all but every twentieth leave, the middle ones first.
        HashSet<int> left = [];
        for (int step = 0; step < count; step++)
        {
            int i = (step + (count / 2)) % count;
            if (i % 20 != 0)
            {
                router.Unsubscribe(all[i].Connection, Topic).ShouldBeTrue();
                left.Add(i);
            }
        }

        router.CountSubscribers("a/b"u8).ShouldBe(count - left.Count);
        router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(count - left.Count);
        for (int i = 0; i < count; i++)
        {
            byte[] expected = left.Contains(i) ? [] : delivery;
            all[i].Link.TakeWritten().ShouldBe(expected, $"connection {i}");
            router.IsSubscribed(all[i].Connection, "a/b"u8).ShouldBe(!left.Contains(i), $"connection {i}");
        }

        // Act and assert: fifty come back.
        foreach (int i in left.Order().Take(50).ToList())
        {
            router.Subscribe(all[i].Connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
            left.Remove(i);
        }

        router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(count - left.Count);
        for (int i = 0; i < count; i++)
        {
            byte[] expected = left.Contains(i) ? [] : delivery;
            all[i].Link.TakeWritten().ShouldBe(expected, $"connection {i}");
        }
    }

    /// <summary>
    /// Proves that the table agrees with a simple model through 20,000 random steps over 24 connections and 9
    /// topics: subscribing (also again, at another QoS), unsubscribing, removing a connection and publishing. After
    /// every step the counts match, and every publish reaches exactly the model's subscribers, each at the QoS the
    /// model holds. The order is fixed by a seed, so a failure repeats.
    /// </summary>
    [Fact]
    public void Changes_RandomOrder_AgreeWithAModel()
    {
        // Arrange
        const int connectionCount = 24;
        const int topicCount = 9;
        const int steps = 20_000;
        Random random = new(36);
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection Link, MqttWireConnection Connection)[] connections = new (TestConnection, MqttWireConnection)[connectionCount];
        for (int i = 0; i < connectionCount; i++)
        {
            connections[i] = Open(harness, $"c{i}");
        }

        string[] topics = new string[topicCount];
        byte[][] utf8Topics = new byte[topicCount][];
        MqttTopic[] encodedTopics = new MqttTopic[topicCount];
        for (int t = 0; t < topicCount; t++)
        {
            topics[t] = $"t/{t}";
            utf8Topics[t] = Encoding.UTF8.GetBytes(topics[t]);
            encodedTopics[t] = MqttTopic.Create(topics[t]);
        }

        // The model: for each topic, who is subscribed and at which QoS.
        Dictionary<int, MqttQoS>[] model = new Dictionary<int, MqttQoS>[topicCount];
        for (int t = 0; t < topicCount; t++)
        {
            model[t] = [];
        }

        // Act and assert
        for (int step = 0; step < steps; step++)
        {
            int c = random.Next(connectionCount);
            int t = random.Next(topicCount);
            switch (random.Next(10))
            {
                case < 4:
                    MqttQoS qos = (MqttQoS)random.Next(2);
                    router.Subscribe(connections[c].Connection, topics[t], qos).ShouldBeTrue();
                    model[t][c] = qos;
                    break;
                case < 7:
                    router.Unsubscribe(connections[c].Connection, topics[t]).ShouldBe(model[t].Remove(c), $"step {step}");
                    break;
                case < 8:
                    int held = model.Count(subscribers => subscribers.Remove(c));
                    router.Remove(connections[c].Connection).ShouldBe(held, $"step {step}");
                    break;
                default:
                    router.Publish(encodedTopics[t], s_hi, MqttQoS.AtLeastOnce).ShouldBe(model[t].Count, $"step {step}");
                    for (int i = 0; i < connectionCount; i++)
                    {
                        byte[] written = connections[i].Link.TakeWritten();
                        if (!model[t].TryGetValue(i, out MqttQoS granted))
                        {
                            written.ShouldBeEmpty($"step {step}, connection {i}");
                            continue;
                        }

                        // At QoS 1 the delivery carries a packet identifier, which the PUBACK then frees.
                        written[0].ShouldBe((byte)(0x30 | ((int)granted << 1)), $"step {step}, connection {i}");
                        if (granted == MqttQoS.AtLeastOnce)
                        {
                            int offset = 2 + 2 + utf8Topics[t].Length;
                            connections[i].Link.Deliver(ServerPackets.PubAck((ushort)((written[offset] << 8) | written[offset + 1])));
                        }
                    }

                    break;
            }

            router.CountSubscribers(utf8Topics[t]).ShouldBe(model[t].Count, $"step {step}");
            router.IsSubscribed(connections[c].Connection, utf8Topics[t]).ShouldBe(model[t].ContainsKey(c), $"step {step}");
        }

        router.TopicCount.ShouldBe(model.Count(subscribers => subscribers.Count > 0));
        for (int i = 0; i < connectionCount; i++)
        {
            router.Remove(connections[i].Connection);
        }

        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the router does what a host needs when it is called from a handler: a client's SUBSCRIBE,
    /// PUBLISH, UNSUBSCRIBE and its end, each passed to the router, subscribe it, deliver its message to the
    /// subscribers, unsubscribe it and remove it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Handler_PassesEveryCallToTheRouter_RoutesBetweenClients()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        harness.Handler.Subscribe = (connection, filter, options) => router.Subscribe(connection, filter, options.QoS)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.Refuse(MqttReasonCode.WildcardSubscriptionsNotSupported);
        harness.Handler.Unsubscribe = (connection, filter) => router.Unsubscribe(connection, filter);
        harness.Handler.Publish = (connection, in publish) =>
        {
            router.Publish(publish, except: connection);
            return MqttPublishResult.Accepted;
        };
        harness.Handler.Closed = (connection, _) => router.Remove(connection);
        TestConnection subscriber = harness.Connect("c1");
        TestConnection leaver = harness.Connect("c2");
        TestConnection publisher = harness.Connect("c3");
        byte[] publish = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0, properties: [], s_hi);

        // Act
        subscriber.Deliver(ServerPackets.BuildSubscribe(packetIdentifier: 1, properties: [], [("a/b", 0), ("a/+", 0)]));
        byte[] subAck = subscriber.TakeWritten();
        leaver.Deliver(ServerPackets.Subscribe);
        leaver.TakeWritten();
        publisher.Deliver(ServerPackets.Subscribe);
        publisher.TakeWritten();
        publisher.Deliver(publish);
        byte[] toSubscriber = subscriber.TakeWritten();
        byte[] toLeaver = leaver.TakeWritten();
        byte[] toPublisher = publisher.TakeWritten();
        leaver.Deliver(ServerPackets.Unsubscribe);
        leaver.TakeWritten();
        subscriber.Deliver(Hex.Parse("E0 00"));
        await subscriber.RunEnded();
        publisher.Deliver(publish);

        // Assert: the exact topic is granted and the wildcard refused with 0xA2; the publisher is the exception.
        subAck.ShouldBe([0x90, 0x05, 0x00, 0x01, 0x00, 0x00, 0xA2]);
        toSubscriber.ShouldBe(publish);
        toLeaver.ShouldBe(publish);
        toPublisher.ShouldBeEmpty();
        leaver.TakeWritten().ShouldBeEmpty();
        router.CountSubscribers("a/b"u8).ShouldBe(1);
        router.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Opens a connected connection.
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
    private static MqttPublish Publish(MqttQoS qos) => new("a/b"u8, s_hi, qos, retain: false);

    /// <summary>
    /// Decodes a PUBLISH a client sent into the message a host is handed, its properties included.
    /// </summary>
    /// <param name="packet">
    /// The whole packet.
    /// </param>
    /// <returns>
    /// The message, a view of <paramref name="packet"/>.
    /// </returns>
    private static MqttPublish Decode(byte[] packet)
    {
        PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket decoded).ShouldBe(MqttReasonCode.Success);
        return new MqttPublish(decoded.Topic, decoded.Payload, decoded.QoS, decoded.Retain, decoded.Properties);
    }
}
