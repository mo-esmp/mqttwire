using System.Text;
using Microsoft.Extensions.Time.Testing;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the retained messages of <see cref="MqttTopicRouter"/> (the retained messages' design): what
/// <c>Retain</c> keeps, replaces, removes and refuses; what a subscribe is sent, by its Retain Handling; the retain
/// flag and No Local on a publish; the limits; a message's lifetime; and what a host gets to write the messages to a
/// storage of its own. The connections are real ones of a server over in-memory links, so what the router sends is
/// read from each connection's link.
/// </summary>
public sealed class TopicRouterRetainedTests
{
    /// <summary>
    /// The topic most tests use, which is the one <see cref="ServerPackets.Delivery(ReadOnlySpan{byte})"/> builds
    /// deliveries for.
    /// </summary>
    private const string Topic = "a/b";

    /// <summary>
    /// The payload "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// The payload "yo", another message of the same length.
    /// </summary>
    private static readonly byte[] s_yo = "yo"u8.ToArray();

    /// <summary>
    /// Proves that a publish with the retain flag is kept, and that a connection that subscribes afterwards is sent
    /// it with the retain flag 1.
    /// </summary>
    [Fact]
    public void Retain_PublishWithTheFlag_IsKeptAndSentToALaterSubscriber()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        MqttRetainResult result = router.Retain(Retained(s_hi));
        bool subscribed = router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        subscribed.ShouldBeTrue();
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 2);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(s_hi)));
    }

    /// <summary>
    /// Proves that a publish without the retain flag is not kept and neither replaces nor removes the message that
    /// is kept, with a payload and with an empty one.
    /// </summary>
    [Fact]
    public void Retain_PublishWithoutTheFlag_IsNotRetainedAndChangesNothing()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));

        // Act
        MqttRetainResult plain = router.Retain(new MqttPublish("a/b"u8, s_yo, MqttQoS.AtMostOnce, retain: false));
        MqttRetainResult empty = router.Retain(new MqttPublish("a/b"u8, [], MqttQoS.AtMostOnce, retain: false),
            out MqttRetainedMessage stored);
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        plain.ShouldBe(MqttRetainResult.NotRetained);
        empty.ShouldBe(MqttRetainResult.NotRetained);
        stored.Topic.Utf8.IsEmpty.ShouldBeTrue();
        router.RetainedCount.ShouldBe(1);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(s_hi)));
    }

    /// <summary>
    /// Proves that a second retained message replaces the first: one message is kept for the topic, and a subscriber
    /// is sent the second.
    /// </summary>
    [Fact]
    public void Retain_SecondMessage_ReplacesTheFirst()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));

        // Act
        MqttRetainResult result = router.Retain(Retained("hello"u8));
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 5);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery("hello"u8)));
    }

    /// <summary>
    /// Proves that a retained publish with an empty payload removes the topic's message, so that a later subscriber
    /// is sent nothing, and that it changes nothing when there is no message to remove.
    /// </summary>
    [Fact]
    public void Retain_EmptyPayload_RemovesTheMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));

        // Act
        MqttRetainResult removed = router.Retain(Retained([]));
        MqttRetainResult nothingLeft = router.Retain(Retained([]));
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        removed.ShouldBe(MqttRetainResult.Cleared);
        nothingLeft.ShouldBe(MqttRetainResult.Unchanged);
        router.RetainedCount.ShouldBe(0);
        router.RetainedBytes.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a retained publish with the payload and the QoS of the message that is kept changes nothing, and
    /// that the same payload at another QoS is stored.
    /// </summary>
    [Fact]
    public void Retain_SamePayloadAndQoS_IsUnchanged()
    {
        // Arrange
        MqttTopicRouter router = new();
        router.Retain(Retained(s_hi), out MqttRetainedMessage first);

        // Act
        MqttRetainResult same = router.Retain(Retained("hi"u8.ToArray()), out MqttRetainedMessage kept);
        MqttRetainResult otherQoS = router.Retain(Retained(s_hi, MqttQoS.AtLeastOnce), out MqttRetainedMessage second);

        // Assert
        same.ShouldBe(MqttRetainResult.Unchanged);
        kept.Payload.Equals(first.Payload).ShouldBeTrue("the copy that was kept is still the one that is kept");
        otherQoS.ShouldBe(MqttRetainResult.Stored);
        second.QoS.ShouldBe(MqttQoS.AtLeastOnce);
        second.Payload.Equals(first.Payload).ShouldBeFalse();
        router.RetainedCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a retained message is sent at the lower of the QoS it was kept with and the QoS of the
    /// subscription.
    /// </summary>
    /// <param name="kept">
    /// The QoS of the retained publish.
    /// </param>
    /// <param name="granted">
    /// The QoS of the subscription.
    /// </param>
    /// <param name="sent">
    /// The QoS the message is sent at.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, MqttQoS.ExactlyOnce, MqttQoS.AtMostOnce)]
    [InlineData(MqttQoS.AtLeastOnce, MqttQoS.ExactlyOnce, MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce, MqttQoS.ExactlyOnce, MqttQoS.ExactlyOnce)]
    [InlineData(MqttQoS.ExactlyOnce, MqttQoS.AtLeastOnce, MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce, MqttQoS.AtMostOnce, MqttQoS.AtMostOnce)]
    [InlineData(MqttQoS.AtLeastOnce, MqttQoS.AtMostOnce, MqttQoS.AtMostOnce)]
    public void Subscribe_RetainedMessage_IsSentAtTheLowerQoS(MqttQoS kept, MqttQoS granted, MqttQoS sent)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi, kept));

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(granted));

        // Assert
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(sent, packetIdentifier: 1, s_hi)));
    }

    /// <summary>
    /// Proves that <see cref="MqttRetainHandling.SendOnSubscribe"/> sends the retained message to a new subscription
    /// and again to one that was there (MQTT-3.8.4-4), and that the overload with a QoS alone does the same.
    /// </summary>
    [Fact]
    public void Subscribe_SendOnSubscribe_SendsToANewAndToARepeatedSubscription()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        byte[] retained = Flagged(ServerPackets.Delivery(s_hi));

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        byte[] first = link.TakeWritten();
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        byte[] second = link.TakeWritten();
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);
        byte[] third = link.TakeWritten();

        // Assert
        first.ShouldBe(retained);
        second.ShouldBe(retained);
        third.ShouldBe(retained);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
    }

    /// <summary>
    /// Proves that <see cref="MqttRetainHandling.SendIfNew"/> sends the retained message to a new subscription, not
    /// to one that was there, and again once the connection has unsubscribed and subscribes anew.
    /// </summary>
    [Fact]
    public void Subscribe_SendIfNew_SendsOnlyToANewSubscription()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        MqttSubscribeOptions options = new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.SendIfNew);
        byte[] retained = Flagged(ServerPackets.Delivery(s_hi));

        // Act
        router.Subscribe(connection, Topic, options);
        byte[] whenNew = link.TakeWritten();
        router.Subscribe(connection, Topic, options);
        byte[] whenThere = link.TakeWritten();
        router.Unsubscribe(connection, Topic);
        router.Subscribe(connection, Topic, options);
        byte[] whenNewAgain = link.TakeWritten();

        // Assert
        whenNew.ShouldBe(retained);
        whenThere.ShouldBeEmpty();
        whenNewAgain.ShouldBe(retained);
    }

    /// <summary>
    /// Proves that the retained message a subscribe is sent carries the Subscription Identifier of that subscribe
    /// (MQTT-3.3.4-3): the first one's, the one that replaced it when the connection subscribed again, and none
    /// after a subscribe without one; and that with <see cref="MqttRetainHandling.SendIfNew"/> a subscription that
    /// was there is sent nothing, and a new one the message with its identifier.
    /// </summary>
    [Fact]
    public void Subscribe_WithAnIdentifier_TheRetainedMessageCarriesIt()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        MqttSubscribeOptions ifNew = new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.SendIfNew,
            subscriptionIdentifier: 5);

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7));
        byte[] first = link.TakeWritten();
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 128));
        byte[] replaced = link.TakeWritten();
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        byte[] cleared = link.TakeWritten();
        router.Subscribe(connection, Topic, ifNew);
        byte[] whenThere = link.TakeWritten();
        router.Unsubscribe(connection, Topic);
        router.Subscribe(connection, Topic, ifNew);
        byte[] whenNew = link.TakeWritten();
        router.Publish(Plain(s_yo));

        // Assert
        first.ShouldBe(Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], s_hi)));
        replaced.ShouldBe(
            Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x80, 0x01], s_hi)));
        cleared.ShouldBe(Flagged(ServerPackets.Delivery(s_hi)));
        whenThere.ShouldBeEmpty();
        whenNew.ShouldBe(Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x05], s_hi)));
        link.TakeWritten().ShouldBe(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x05], s_yo));
    }

    /// <summary>
    /// Proves that a retained message with a lifetime and properties is sent to a subscribe that has a Subscription
    /// Identifier with what is left of the lifetime, then the identifier, then the properties.
    /// </summary>
    [Fact]
    public void Subscribe_WithAnIdentifierToARetainedMessageWithALifetimeAndProperties_WritesItBetweenThem()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Decode(Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x02, 0x00, 0x00, 0x00, 0x3C, .. ServerPackets.EveryPropertyBytes], s_hi))));

        // Act
        clock.Advance(TimeSpan.FromSeconds(20));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7));

        // Assert: 40 of the 60 seconds are left.
        link.TakeWritten().ShouldBe(
        [
            .. Hex.Parse("31 2A 00 03 61 2F 62 22 02 00 00 00 28 0B 07"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69,
        ]);
    }

    /// <summary>
    /// Proves that <see cref="MqttRetainHandling.DoNotSend"/> sends no retained message, to a new subscription or to
    /// one that was there, and that the subscription is made all the same.
    /// </summary>
    [Fact]
    public void Subscribe_DoNotSend_SendsNothing()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        MqttSubscribeOptions options = new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.DoNotSend);

        // Act
        bool first = router.Subscribe(connection, Topic, options);
        bool second = router.Subscribe(connection, Topic, options);

        // Assert
        first.ShouldBeTrue();
        second.ShouldBeTrue();
        link.TakeWritten().ShouldBeEmpty();
        router.IsSubscribed(connection, "a/b"u8).ShouldBeTrue();
    }

    /// <summary>
    /// Proves the retain flag of a forwarded publish: a subscriber that asked for Retain As Published gets the flag
    /// the publish has, and one that did not gets 0 whatever the publish has (MQTT-3.3.1-12, MQTT-3.3.1-13), through
    /// both of the router's publishes.
    /// </summary>
    /// <param name="fromPublisher">
    /// Whether the message is sent with <see cref="MqttTopicRouter.PublishFrom"/>.
    /// </param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Publish_RetainAsPublished_KeepsTheFlagOfThePublish(bool fromPublisher)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection asPublished, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection plain, MqttWireConnection second) = Open(harness, "c2");
        (_, MqttWireConnection publisher) = Open(harness, "c3");
        router.Subscribe(first, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, retainAsPublished: true));
        router.Subscribe(second, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Act
        int withFlag = Send(router, publisher, fromPublisher, retain: true);
        int withoutFlag = Send(router, publisher, fromPublisher, retain: false);

        // Assert
        withFlag.ShouldBe(2);
        withoutFlag.ShouldBe(2);
        asPublished.TakeWritten().ShouldBe(
            [.. Flagged(ServerPackets.Delivery(s_hi)), .. ServerPackets.Delivery(s_hi)]);
        plain.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_hi)]);
    }

    /// <summary>
    /// Proves that subscribing again changes Retain As Published in place: the same subscriber gets the flag of the
    /// publish after it asked for it, and 0 after it asked again without.
    /// </summary>
    [Fact]
    public void Subscribe_AgainWithAnotherRetainAsPublished_ChangesTheOption()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Act
        router.Publish(Retained(s_hi));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, retainAsPublished: true));
        router.Publish(Retained(s_hi));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        router.Publish(Retained(s_hi));

        // Assert
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery(s_hi), .. Flagged(ServerPackets.Delivery(s_hi)), .. ServerPackets.Delivery(s_hi),
        ]);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
    }

    /// <summary>
    /// Proves No Local (MQTT-3.8.3-3): <see cref="MqttTopicRouter.PublishFrom"/> does not send a message back to the
    /// connection that published it when that connection's subscription asked for No Local, sends it back to a
    /// publisher that did not ask, and sends it to every other subscriber, also to one that asked for No Local.
    /// </summary>
    [Fact]
    public void PublishFrom_PublisherAskedForNoLocal_DoesNotGetItsOwnMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection noLocalLink, MqttWireConnection noLocal) = Open(harness, "c1");
        (TestConnection echoLink, MqttWireConnection echo) = Open(harness, "c2");
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "c3");
        router.Subscribe(noLocal, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));
        router.Subscribe(echo, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        router.Subscribe(other, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));

        // Act
        int fromNoLocal = router.PublishFrom(noLocal, Plain(s_hi));
        int fromEcho = router.PublishFrom(echo, Plain(s_yo));

        // Assert
        fromNoLocal.ShouldBe(2);
        fromEcho.ShouldBe(3);
        noLocalLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_yo));
        echoLink.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_yo)]);
        otherLink.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_yo)]);
    }

    /// <summary>
    /// Proves that No Local goes by the client id, as MQTT has it (MQTT-3.8.3-3), not by the connection: a
    /// connection that was taken over and is still handing a publish on does not have it sent to the connection that
    /// replaced it, which has the same client id and asked for No Local; a connection with another client id still
    /// gets it.
    /// </summary>
    [Fact]
    public void PublishFrom_ConnectionThatWasTakenOver_IsNotSentToItsReplacementThatAskedForNoLocal()
    {
        // Arrange: the second connection with the client id "c1" takes the first one over.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (_, MqttWireConnection takenOver) = Open(harness, "c1");
        (TestConnection replacementLink, MqttWireConnection replacement) = Open(harness, "c1");
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "c2");
        router.Subscribe(replacement, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));
        router.Subscribe(other, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));

        // Act: the publish the first connection was still handling when it was taken over.
        int taken = router.PublishFrom(takenOver, Plain(s_hi));

        // Assert
        ReferenceEquals(takenOver, replacement).ShouldBeFalse();
        replacement.ClientId.ShouldBe(takenOver.ClientId);
        taken.ShouldBe(1);
        replacementLink.TakeWritten().ShouldBeEmpty();
        otherLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that subscribing again changes No Local in place, that a publisher that is not subscribed changes
    /// nothing, and that <see cref="MqttTopicRouter.Publish(in MqttPublish, MqttWireConnection?)"/> does not look at
    /// No Local at all.
    /// </summary>
    [Fact]
    public void PublishFrom_NoLocalChangedOrNotAsked_FollowsTheSubscriptionAsItIs()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection subscriber) = Open(harness, "c1");
        (_, MqttWireConnection stranger) = Open(harness, "c2");
        router.Subscribe(subscriber, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));

        // Act
        int own = router.PublishFrom(subscriber, Plain("m1"u8));
        int fromStranger = router.PublishFrom(stranger, Plain("m2"u8));
        int withoutPublisher = router.Publish(Plain("m3"u8));
        router.Subscribe(subscriber, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        int ownAfterAskingAgain = router.PublishFrom(subscriber, Plain("m4"u8));

        // Assert
        own.ShouldBe(0);
        fromStranger.ShouldBe(1);
        withoutPublisher.ShouldBe(1);
        ownAfterAskingAgain.ShouldBe(1);
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery("m2"u8), .. ServerPackets.Delivery("m3"u8), .. ServerPackets.Delivery("m4"u8),
        ]);
    }

    /// <summary>
    /// Proves that a subscriber that asked for No Local is still sent the topic's retained message when it
    /// subscribes: No Local is about a client's own publishes, not about the store.
    /// </summary>
    [Fact]
    public void Subscribe_WithNoLocal_IsStillSentTheRetainedMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));

        // Assert
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(s_hi)));
    }

    /// <summary>
    /// Proves the limit on the number of retained messages: a message for one topic more is refused with
    /// <see cref="MqttRetainResult.Full"/> and changes nothing, a message that replaces one is taken at the limit,
    /// and removing one makes room.
    /// </summary>
    [Fact]
    public void Retain_PastTheNumberLimit_IsFullAndChangesNothing()
    {
        // Arrange
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedMessages = 2 });
        router.Retain(RetainedTo("t/1"u8, s_hi));
        router.Retain(RetainedTo("t/2"u8, s_hi));

        // Act
        MqttRetainResult third = router.Retain(RetainedTo("t/3"u8, s_hi), out MqttRetainedMessage stored);
        int countWhenFull = router.RetainedCount;
        long bytesWhenFull = router.RetainedBytes;
        MqttRetainResult replaced = router.Retain(RetainedTo("t/2"u8, s_yo));
        MqttRetainResult removed = router.Retain(RetainedTo("t/1"u8, []));
        MqttRetainResult thirdAgain = router.Retain(RetainedTo("t/3"u8, s_hi));

        // Assert
        third.ShouldBe(MqttRetainResult.Full);
        stored.Topic.Utf8.IsEmpty.ShouldBeTrue();
        countWhenFull.ShouldBe(2);
        bytesWhenFull.ShouldBe(2 * (3 + 2));
        replaced.ShouldBe(MqttRetainResult.Stored);
        removed.ShouldBe(MqttRetainResult.Cleared);
        thirdAgain.ShouldBe(MqttRetainResult.Stored);
        router.RetainedCount.ShouldBe(2);
    }

    /// <summary>
    /// Proves the limit on the bytes of the retained messages, counted as the topic and the payload of each: a
    /// replacement that does not fit is refused with <see cref="MqttRetainResult.Full"/>, and the message that was
    /// kept for the topic stays and is what a subscriber is sent.
    /// </summary>
    [Fact]
    public void Retain_ReplacementPastTheBytesLimit_IsFullAndKeepsTheMessageThatWasThere()
    {
        // Arrange: room for the topic "a/b" and four bytes of payload.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedBytes = 3 + 4 });
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));

        // Act
        MqttRetainResult tooLarge = router.Retain(Retained("hello"u8));
        MqttRetainResult fits = router.Retain(Retained("four"u8));
        MqttRetainResult otherTopic = router.Retain(RetainedTo("c"u8, []));
        MqttRetainResult noRoom = router.Retain(RetainedTo("c"u8, "x"u8));
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        tooLarge.ShouldBe(MqttRetainResult.Full);
        fits.ShouldBe(MqttRetainResult.Stored);
        otherTopic.ShouldBe(MqttRetainResult.Unchanged);
        noRoom.ShouldBe(MqttRetainResult.Full);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 4);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery("four"u8)));
    }

    /// <summary>
    /// Proves that a router whose limit on the number of messages is 0 keeps none, and that a negative limit and no
    /// options at all are the caller's bug.
    /// </summary>
    [Fact]
    public void Constructor_LimitOfZeroOrBelow_KeepsNothingOrThrows()
    {
        // Arrange
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedMessages = 0 });

        // Act
        MqttRetainResult result = router.Retain(Retained(s_hi));
        Action negativeCount = static () => _ = new MqttTopicRouter(new MqttTopicRouterOptions { MaxRetainedMessages = -1 });
        Action negativeBytes = static () => _ = new MqttTopicRouter(new MqttTopicRouterOptions { MaxRetainedBytes = -1 });

        // The null is the point of the call: it is the caller's bug the constructor must refuse.
        Action none = static () => _ = new MqttTopicRouter(options: null!);

        // Assert
        result.ShouldBe(MqttRetainResult.Full);
        router.RetainedCount.ShouldBe(0);
        negativeCount.ShouldThrow<ArgumentOutOfRangeException>();
        negativeBytes.ShouldThrow<ArgumentOutOfRangeException>();
        none.ShouldThrow<ArgumentNullException>();
    }

    /// <summary>
    /// Proves that a retained message stays when the topic's last subscriber unsubscribes and when a connection is
    /// removed, and that a message for a topic nobody ever subscribed to is kept until somebody does.
    /// </summary>
    [Fact]
    public void Retain_MessageOutlivesItsSubscribers()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "c2");
        router.Retain(Retained(s_hi));
        MqttSubscribeOptions quiet = new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.DoNotSend);

        // Act
        router.Subscribe(first, Topic, quiet);
        router.Unsubscribe(first, Topic);
        router.Subscribe(second, Topic, quiet);
        router.Remove(second);
        int topicsWithSubscribers = router.TopicCount;
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce);

        // Assert
        topicsWithSubscribers.ShouldBe(0);
        router.RetainedCount.ShouldBe(1);
        firstLink.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(s_hi)));
        secondLink.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that the router keeps a message for exactly the topics it adds a subscription for: a topic of 65,526
    /// bytes is kept, and one of 65,527 bytes and one that begins with <c>$share/</c> are not retained, through a
    /// publish and through the host's own overload, without a limit being spent on them.
    /// </summary>
    [Fact]
    public void Retain_TopicNoSubscriptionIsAddedFor_IsNotRetained()
    {
        // Arrange
        const int limit = 65_526;
        MqttTopicRouter router = new();
        byte[] longest = [.. Enumerable.Repeat((byte)'a', limit)];
        byte[] tooLong = [.. Enumerable.Repeat((byte)'a', limit + 1)];

        // Act
        MqttRetainResult kept = router.Retain(new MqttPublish(longest, s_hi, MqttQoS.AtMostOnce, retain: true));
        long bytesAfterTheLongest = router.RetainedBytes;
        MqttRetainResult refused = router.Retain(new MqttPublish(tooLong, s_hi, MqttQoS.AtMostOnce, retain: true));
        MqttRetainResult shared = router.Retain(RetainedTo("$share/g/a"u8, s_hi), out MqttRetainedMessage stored);
        MqttRetainResult sharedOfTheHost = router.Retain(MqttTopic.Create("$share/g/a"), s_hi, MqttQoS.AtMostOnce);

        // Assert
        kept.ShouldBe(MqttRetainResult.Stored);
        bytesAfterTheLongest.ShouldBe(limit + 2);
        refused.ShouldBe(MqttRetainResult.NotRetained);
        shared.ShouldBe(MqttRetainResult.NotRetained);
        stored.Topic.Utf8.IsEmpty.ShouldBeTrue();
        sharedOfTheHost.ShouldBe(MqttRetainResult.NotRetained);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(limit + 2);
    }

    /// <summary>
    /// Proves that a retained message with a lifetime is sent to a subscriber before its time has passed and not
    /// after it, and that the subscribe that finds it expired takes it out of the store and out of the limits.
    /// </summary>
    [Fact]
    public void Subscribe_MessagePastItsLifetime_IsNotSentAndIsTakenOut()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection earlyLink, MqttWireConnection early) = Open(harness, "c1");
        (TestConnection lateLink, MqttWireConnection late) = Open(harness, "c2");
        MqttRetainResult result = router.Retain(Expiring(seconds: 5, s_hi));

        // Act
        clock.Advance(TimeSpan.FromSeconds(4));
        router.Subscribe(early, Topic, MqttQoS.AtMostOnce);
        int countBefore = router.RetainedCount;
        clock.Advance(TimeSpan.FromSeconds(1));
        router.Subscribe(late, Topic, MqttQoS.AtMostOnce);

        // Assert: the early subscriber is sent it with the one second that is left of its five.
        result.ShouldBe(MqttRetainResult.Stored);
        countBefore.ShouldBe(1);
        earlyLink.TakeWritten().ShouldBe(Hex.Parse("31 0D 00 03 61 2F 62 05 02 00 00 00 01 68 69"));
        lateLink.TakeWritten().ShouldBeEmpty();
        router.RetainedCount.ShouldBe(0);
        router.RetainedBytes.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a retained message with a lifetime is sent with what is left of it as its Message Expiry Interval
    /// (MQTT 5, 3.3.2.3.3): of 60 seconds, 40 after 20 have gone by; and that a message without a lifetime is sent
    /// with no property.
    /// </summary>
    [Fact]
    public void Subscribe_RetainedMessageWithALifetime_IsSentWithWhatIsLeftOfIt()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Expiring(seconds: 60, s_hi));
        router.Retain(RetainedTo("c"u8, s_yo));

        // Act
        clock.Advance(TimeSpan.FromSeconds(20));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        byte[] withALifetime = link.TakeWritten();
        router.Subscribe(connection, "c", new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        withALifetime.ShouldBe(Hex.Parse("31 0D 00 03 61 2F 62 05 02 00 00 00 28 68 69"));
        link.TakeWritten().ShouldBe(Hex.Parse("31 06 00 01 63 00 79 6F"));
    }

    /// <summary>
    /// Proves that a retained message whose lifetime passes while it waits for the subscriber's window is not
    /// written: it passed the store's check when the connection subscribed, waited behind a delivery the client had
    /// not acknowledged, and is dropped when the window opens after its time.
    /// </summary>
    [Fact]
    public void Subscribe_RetainedMessageThatExpiresWhileItWaits_IsNotWritten()
    {
        // Arrange: a window of one, taken by a delivery the client has not acknowledged. The router's clock and the
        // server's are the harness's one clock here, as a host's are one clock.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), harness.Time);
        TestConnection link = harness.Connect(connect: ServerPackets.ConnectReceiveMaximum1);
        MqttWireConnection connection = link.Connection.ShouldNotBeNull();
        router.Retain(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce, TimeSpan.FromSeconds(10));
        connection.TrySend(MqttTopic.Create("x"), s_yo, MqttQoS.AtLeastOnce);
        link.TakeWritten();

        // Act: the retained message is taken and waits; its lifetime passes; the window opens.
        bool subscribed = router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtLeastOnce));
        int waiting = connection.GetCounts().WaitingDeliveries;
        harness.Time.Advance(TimeSpan.FromSeconds(10));
        link.Deliver(ClientPackets.PubAck1);

        // Assert
        subscribed.ShouldBeTrue();
        waiting.ShouldBe(1);
        link.TakeWritten().ShouldBeEmpty();
        connection.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a store that is full of messages past their lifetime takes a new message: before it answers
    /// <see cref="MqttRetainResult.Full"/> it takes out what has expired.
    /// </summary>
    [Fact]
    public void Retain_StoreFullOfExpiredMessages_TakesANewOne()
    {
        // Arrange
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedMessages = 2 }, clock);
        router.Retain(MqttTopic.Create("t/1"), s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(5));
        router.Retain(MqttTopic.Create("t/2"), s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(5));

        // Act
        MqttRetainResult whileAlive = router.Retain(RetainedTo("t/3"u8, s_hi));
        clock.Advance(TimeSpan.FromSeconds(5));
        MqttRetainResult afterTheyExpired = router.Retain(RetainedTo("t/3"u8, s_hi));

        // Assert
        whileAlive.ShouldBe(MqttRetainResult.Full);
        afterTheyExpired.ShouldBe(MqttRetainResult.Stored);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 2);
    }

    /// <summary>
    /// Proves that a store that is full of messages that do not expire refuses a message without looking through
    /// what it keeps: however often it refuses, it makes no pass over the table. A pass under the store's lock would
    /// make every refusal cost as much as the store is large, and hold up every other retained publish.
    /// </summary>
    [Fact]
    public void Retain_RefusedWithNothingThatExpires_MakesNoPassOverTheStore()
    {
        // Arrange
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedMessages = 2 });
        router.Retain(RetainedTo("t/1"u8, s_hi));
        router.Retain(RetainedTo("t/2"u8, s_hi));

        // Act
        for (int i = 0; i < 100; i++)
        {
            router.Retain(RetainedTo("t/3"u8, s_hi)).ShouldBe(MqttRetainResult.Full);
        }

        // Assert
        router.RetainedSweeps.ShouldBe(0);
        router.RetainedCount.ShouldBe(2);
    }

    /// <summary>
    /// Proves when the store does look for messages past their lifetime before it refuses: not while the earliest
    /// lifetime has still to pass, once when it has passed, and not again afterwards, also when the message that
    /// would have expired first was replaced by one that does not expire.
    /// </summary>
    [Fact]
    public void Retain_RefusedWithMessagesThatExpire_MakesAPassOnlyWhenALifetimeHasPassed()
    {
        // Arrange: of three messages one expires after 5 seconds and one after 60.
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedMessages = 3 }, clock);
        router.Retain(MqttTopic.Create("t/1"), s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(5));
        router.Retain(MqttTopic.Create("t/2"), s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(60));
        router.Retain(RetainedTo("t/3"u8, s_hi));

        // Act
        MqttRetainResult beforeAnyIsDue = router.Retain(RetainedTo("t/4"u8, s_hi));
        int sweepsBeforeAnyIsDue = router.RetainedSweeps;
        clock.Advance(TimeSpan.FromSeconds(5));
        MqttRetainResult whenTheFirstIsDue = router.Retain(RetainedTo("t/4"u8, s_hi));
        int sweepsWhenTheFirstIsDue = router.RetainedSweeps;
        MqttRetainResult fullAgain = router.Retain(RetainedTo("t/5"u8, s_hi));
        int sweepsWhenFullAgain = router.RetainedSweeps;

        // The message that expires next is replaced by one that does not: nothing is left that can expire.
        router.Retain(RetainedTo("t/2"u8, s_yo)).ShouldBe(MqttRetainResult.Stored);
        clock.Advance(TimeSpan.FromSeconds(120));
        MqttRetainResult afterNothingExpires = router.Retain(RetainedTo("t/5"u8, s_hi));

        // Assert
        beforeAnyIsDue.ShouldBe(MqttRetainResult.Full);
        sweepsBeforeAnyIsDue.ShouldBe(0);
        whenTheFirstIsDue.ShouldBe(MqttRetainResult.Stored);
        sweepsWhenTheFirstIsDue.ShouldBe(1);
        fullAgain.ShouldBe(MqttRetainResult.Full);
        sweepsWhenFullAgain.ShouldBe(1);
        afterNothingExpires.ShouldBe(MqttRetainResult.Full);
        router.RetainedSweeps.ShouldBe(1);
        router.RetainedCount.ShouldBe(3);
    }

    /// <summary>
    /// Proves that what a retained message counts with against the bytes limit is added in 64 bits: a topic, a
    /// payload and properties whose lengths together pass what an <see cref="int"/> holds give a number above every
    /// limit, not a negative one that would pass for room and take the store's count down.
    /// </summary>
    [Fact]
    public void Charge_TopicPayloadAndPropertiesPastWhatAnIntHolds_IsAddedIn64Bits()
    {
        // Arrange
        const int topicBytes = 65_526;

        // Act
        long charge = RetainedMessage.GetCharge(topicBytes, int.MaxValue, int.MaxValue);
        long small = RetainedMessage.GetCharge(3, 2, 4);

        // Assert
        charge.ShouldBe(4_295_032_820L);
        small.ShouldBe(9L);
    }

    /// <summary>
    /// Proves that a lifetime longer than MQTT can carry is kept as the longest it can, 4,294,967,295 seconds, and
    /// neither throws nor expires at once: the message is still sent when most of that time is left.
    /// </summary>
    [Fact]
    public void Retain_LifetimeLongerThanMqttCarries_IsKeptAsTheLongest()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        MqttRetainResult result = router.Retain(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, TimeSpan.MaxValue);
        clock.Advance(TimeSpan.FromDays(365));
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        link.TakeWritten().ShouldNotBeEmpty();
    }

    /// <summary>
    /// Proves that publishing a message with a lifetime again starts its lifetime again, so it is stored and not
    /// unchanged; that a lifetime of zero removes the topic's message as an empty payload does; and that a later
    /// message without a lifetime does not expire.
    /// </summary>
    [Fact]
    public void Retain_MessageWithALifetime_StartsAgainAndZeroRemoves()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        MqttSubscribeOptions options = new(MqttQoS.AtMostOnce);
        router.Retain(Expiring(seconds: 5, s_hi));

        // Act
        clock.Advance(TimeSpan.FromSeconds(4));
        MqttRetainResult again = router.Retain(Expiring(seconds: 5, s_hi), out MqttRetainedMessage stored);
        clock.Advance(TimeSpan.FromSeconds(4));
        router.Subscribe(connection, Topic, options);
        byte[] eightSecondsIn = link.TakeWritten();
        MqttRetainResult zero = router.Retain(Expiring(seconds: 0, s_hi));
        int countAfterZero = router.RetainedCount;
        MqttRetainResult forGood = router.Retain(Retained(s_yo));
        clock.Advance(TimeSpan.FromDays(365));
        router.Subscribe(connection, Topic, options);

        // Assert
        again.ShouldBe(MqttRetainResult.Stored);
        stored.MessageExpiryInterval.ShouldBe(TimeSpan.FromSeconds(5));

        // Stored again after 4 seconds with 5 more; 4 seconds later 1 is left.
        eightSecondsIn.ShouldBe(Hex.Parse("31 0D 00 03 61 2F 62 05 02 00 00 00 01 68 69"));
        zero.ShouldBe(MqttRetainResult.Cleared);
        countAfterZero.ShouldBe(0);
        forGood.ShouldBe(MqttRetainResult.Stored);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(s_yo)));
    }

    /// <summary>
    /// Proves what <c>Retain</c> hands out for a host that writes the messages to a storage of its own: for a stored
    /// message the router's own topic and payload, which still hold the message after the buffer the publish was read
    /// from is overwritten, with the QoS and the lifetime of the publish; for an unchanged one the message that is
    /// kept; for a removed one its topic and an empty payload.
    /// </summary>
    [Fact]
    public void Retain_OutStored_IsTheMessageAsTheRouterKeepsIt()
    {
        // Arrange
        MqttTopicRouter router = new();
        byte[] packet = Flagged(ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, packetIdentifier: 1,
            properties: [0x02, 0x00, 0x00, 0x00, 0x3C], payload: "hi"u8));

        // Act
        MqttRetainResult result = router.Retain(Decode(packet), out MqttRetainedMessage stored);
        Array.Fill(packet, (byte)0xEE);
        router.Retain(RetainedTo("c"u8, s_yo), out MqttRetainedMessage plain);
        MqttRetainResult unchangedResult = router.Retain(RetainedTo("c"u8, s_yo), out MqttRetainedMessage unchanged);
        MqttRetainResult clearedResult = router.Retain(RetainedTo("c"u8, []), out MqttRetainedMessage cleared);

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        stored.Topic.ToString().ShouldBe("a/b");
        stored.Payload.ToArray().ShouldBe(s_hi);
        stored.QoS.ShouldBe(MqttQoS.AtLeastOnce);
        stored.MessageExpiryInterval.ShouldBe(TimeSpan.FromSeconds(60));
        plain.MessageExpiryInterval.ShouldBeNull();
        unchangedResult.ShouldBe(MqttRetainResult.Unchanged);
        unchanged.Topic.ToString().ShouldBe("c");
        unchanged.Payload.Equals(plain.Payload).ShouldBeTrue();
        clearedResult.ShouldBe(MqttRetainResult.Cleared);
        cleared.Topic.ToString().ShouldBe("c");
        cleared.Payload.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves the round trip a host's storage makes: a QoS 1 message one router kept and handed out is given to a
    /// second router, after the buffer it was read from has been overwritten, and a subscriber of the second is sent
    /// the same message at QoS 1.
    /// </summary>
    [Fact]
    public void Retain_StoredMessageGivenToAnotherRouter_IsSentAsItWasKept()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter first = new();
        MqttTopicRouter second = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] packet = Flagged(ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, packetIdentifier: 7,
            properties: [], payload: "hi"u8));
        first.Retain(Decode(packet), out MqttRetainedMessage stored);
        Array.Fill(packet, (byte)0xEE);

        // Act
        MqttRetainResult loaded = second.Retain(MqttTopic.Create(stored.Topic.Utf8), stored.Payload.Span, stored.QoS,
            stored.MessageExpiryInterval);
        second.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.ExactlyOnce));

        // Assert
        loaded.ShouldBe(MqttRetainResult.Stored);
        link.TakeWritten().ShouldBe(Flagged(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi)));
    }

    /// <summary>
    /// Proves that a retained message keeps the properties of its publish, but for its Topic Alias: a later
    /// subscriber is written them after the buffer the publish was read from is overwritten, they count in
    /// <see cref="MqttTopicRouter.RetainedBytes"/>, and <see cref="MqttRetainedMessage.Properties"/> reads them back.
    /// </summary>
    [Fact]
    public void Retain_PublishWithProperties_IsSentToALaterSubscriberWithThem()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] packet = Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            [0x23, 0x00, 0x01, .. ServerPackets.EveryPropertyBytes], "hi"u8));

        // Act
        MqttRetainResult result = router.Retain(Decode(packet), out MqttRetainedMessage stored);
        Array.Fill(packet, (byte)0xEE);
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        router.RetainedBytes.ShouldBe(3 + 2 + 27);
        link.TakeWritten().ShouldBe(
            [.. Hex.Parse("31 23 00 03 61 2F 62 1B"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69]);
        MqttMessageProperties properties = stored.Properties;
        properties.Span.ToArray().ShouldBe(ServerPackets.EveryPropertyBytes);
        properties.PayloadFormat.ShouldBe(MqttPayloadFormat.Utf8);
        properties.GetContentType().ShouldBe("text");
        properties.GetResponseTopic().ShouldBe("r/1");
        properties.CorrelationData.ToArray().ShouldBe(new byte[] { 0x01, 0x02 });
    }

    /// <summary>
    /// Proves that the properties take part in telling whether a retained publish changes the message that is kept:
    /// the same properties, also with a Topic Alias, which is not kept, are <see cref="MqttRetainResult.Unchanged"/>,
    /// and other properties, or none, are <see cref="MqttRetainResult.Stored"/> with the payload and QoS unchanged.
    /// </summary>
    [Fact]
    public void Retain_SamePayloadWithSameOrOtherProperties_IsUnchangedOrStored()
    {
        // Arrange
        MqttTopicRouter router = new();
        router.Retain(WithProperties(ServerPackets.EveryPropertyBytes), out MqttRetainedMessage first);

        // Act
        MqttRetainResult same = router.Retain(WithProperties(ServerPackets.EveryPropertyBytes),
            out MqttRetainedMessage kept);
        MqttRetainResult sameWithAlias = router.Retain(
            WithProperties([0x23, 0x00, 0x01, .. ServerPackets.EveryPropertyBytes]));
        MqttRetainResult other = router.Retain(
            WithProperties([.. ServerPackets.EveryPropertyBytes, 0x26, 0x00, 0x01, 0x6B, 0x00, 0x01, 0x77]),
            out MqttRetainedMessage replaced);
        long bytesWithOther = router.RetainedBytes;
        MqttRetainResult none = router.Retain(Retained(s_hi), out MqttRetainedMessage withNone);

        // Assert
        same.ShouldBe(MqttRetainResult.Unchanged);
        kept.Payload.Equals(first.Payload).ShouldBeTrue("the copy that was kept is still the one that is kept");
        sameWithAlias.ShouldBe(MqttRetainResult.Unchanged);
        other.ShouldBe(MqttRetainResult.Stored);
        replaced.Properties.Length.ShouldBe(27 + 7);
        bytesWithOther.ShouldBe(3 + 2 + 27 + 7);
        none.ShouldBe(MqttRetainResult.Stored);
        withNone.Properties.IsEmpty.ShouldBeTrue();
        router.RetainedBytes.ShouldBe(3 + 2);
        router.RetainedCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that the properties of a retained message count against
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>: with room for the topic, the payload and 27 bytes of
    /// properties, those 27 are stored, 34 are <see cref="MqttRetainResult.Full"/> and leave the kept message as it
    /// was, from the client and from the host alike.
    /// </summary>
    [Fact]
    public void Retain_PropertiesPastTheBytesLimit_AreFullAndKeepTheMessageThatWasThere()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedBytes = 3 + 2 + 27 });
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] tooMany = [.. ServerPackets.EveryPropertyBytes, 0x26, 0x00, 0x01, 0x6B, 0x00, 0x01, 0x77];
        MqttMessageProperties tooManyOfTheHost = MqttMessageProperties.CopyFrom(WithProperties(tooMany));

        // Act
        MqttRetainResult fits = router.Retain(WithProperties(ServerPackets.EveryPropertyBytes));
        MqttRetainResult full = router.Retain(WithProperties(tooMany));
        MqttRetainResult fullOfTheHost = router.Retain(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce,
            expiresIn: null, tooManyOfTheHost);
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);

        // Assert
        fits.ShouldBe(MqttRetainResult.Stored);
        full.ShouldBe(MqttRetainResult.Full);
        fullOfTheHost.ShouldBe(MqttRetainResult.Full);
        router.RetainedBytes.ShouldBe(3 + 2 + 27);
        link.TakeWritten().ShouldBe(
            [.. Hex.Parse("31 23 00 03 61 2F 62 1B"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69]);
    }

    /// <summary>
    /// Proves the round trip a host's storage makes with properties: a QoS 1 message with a lifetime and properties
    /// that one router kept and handed out is given to a second router through
    /// <see cref="MqttTopicRouter.Retain(MqttTopic, ReadOnlySpan{byte}, MqttQoS, TimeSpan?, MqttMessageProperties)"/>,
    /// after the buffer it was read from has been overwritten, and a subscriber of each router is written the same
    /// bytes.
    /// </summary>
    [Fact]
    public void Retain_StoredMessageWithPropertiesGivenToAnotherRouter_IsWrittenTheSame()
    {
        // Arrange: the routers' clock and the server's are the harness's one clock, so that no time passes.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter first = new(new MqttTopicRouterOptions(), harness.Time);
        MqttTopicRouter second = new(new MqttTopicRouterOptions(), harness.Time);
        (TestConnection firstLink, MqttWireConnection firstConnection) = Open(harness, "c1");
        (TestConnection secondLink, MqttWireConnection secondConnection) = Open(harness, "c2");
        byte[] packet = Flagged(ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, packetIdentifier: 7,
            [0x02, 0x00, 0x00, 0x00, 0x3C, .. ServerPackets.EveryPropertyBytes], "hi"u8));
        first.Retain(Decode(packet), out MqttRetainedMessage stored);
        Array.Fill(packet, (byte)0xEE);

        // Act
        MqttRetainResult loaded = second.Retain(MqttTopic.Create(stored.Topic.Utf8), stored.Payload.Span, stored.QoS,
            stored.MessageExpiryInterval, stored.Properties);
        first.Subscribe(firstConnection, Topic, new MqttSubscribeOptions(MqttQoS.ExactlyOnce));
        second.Subscribe(secondConnection, Topic, new MqttSubscribeOptions(MqttQoS.ExactlyOnce));

        // Assert
        byte[] expected =
        [
            .. Hex.Parse("33 2A 00 03 61 2F 62 00 01 20 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes,
            0x68, 0x69,
        ];
        loaded.ShouldBe(MqttRetainResult.Stored);
        firstLink.TakeWritten().ShouldBe(expected);
        secondLink.TakeWritten().ShouldBe(expected);
        second.RetainedBytes.ShouldBe(first.RetainedBytes);
    }

    /// <summary>
    /// Proves that a message of the host's own is copied: two messages loaded from one buffer that is refilled
    /// between them are each kept as they were given, and changing the buffer after the call changes nothing a
    /// subscriber is sent.
    /// </summary>
    [Fact]
    public void Retain_MessageOfTheHost_IsCopied()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] buffer = "m1"u8.ToArray();

        // Act
        MqttRetainResult first = router.Retain(MqttTopic.Create("t/1"), buffer, MqttQoS.AtMostOnce);
        "m2"u8.CopyTo(buffer);
        MqttRetainResult second = router.Retain(MqttTopic.Create("t/2"), buffer, MqttQoS.AtMostOnce);
        Array.Fill(buffer, (byte)0xEE);
        router.Subscribe(connection, "t/1", MqttQoS.AtMostOnce);
        router.Subscribe(connection, "t/2", MqttQoS.AtMostOnce);

        // Assert
        first.ShouldBe(MqttRetainResult.Stored);
        second.ShouldBe(MqttRetainResult.Stored);
        link.TakeWritten().ShouldBe(
        [
            .. Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "t/1"u8, packetIdentifier: 0, [], "m1"u8)),
            .. Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "t/2"u8, packetIdentifier: 0, [], "m2"u8)),
        ]);
    }

    /// <summary>
    /// Proves that a message of the host's own that still waits to be written to a subscriber is written as it was
    /// given, also when the host changes its buffer meanwhile.
    /// </summary>
    [Fact]
    public void Retain_MessageOfTheHostWhileADeliveryWaits_IsWrittenAsItWasGiven()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] buffer = "hi"u8.ToArray();
        router.Retain(ServerHarness.Topic, buffer, MqttQoS.AtMostOnce);
        link.Link.HoldWrites();

        // Act
        connection.TrySend(ServerHarness.Topic, s_yo, MqttQoS.AtMostOnce);
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);
        Array.Fill(buffer, (byte)0xEE);
        router.Retain(ServerHarness.Topic, [], MqttQoS.AtMostOnce);
        link.CompleteHeldWrites();

        // Assert
        link.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_yo), .. Flagged(ServerPackets.Delivery(s_hi))]);
        router.RetainedCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves the rest of the host's own overload: an empty payload removes, a payload equal to what is kept changes
    /// nothing, a lifetime is honoured, a lifetime of zero or less removes, and the caller's bugs throw and change
    /// nothing.
    /// </summary>
    [Fact]
    public void Retain_MessageOfTheHost_FollowsTheSameRules()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        FakeTimeProvider clock = new();
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), clock);
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        MqttTopic topic = ServerHarness.Topic;

        // Act
        MqttRetainResult stored = router.Retain(topic, s_hi, MqttQoS.AtLeastOnce);
        MqttRetainResult unchanged = router.Retain(topic, "hi"u8, MqttQoS.AtLeastOnce);
        MqttRetainResult cleared = router.Retain(topic, [], MqttQoS.AtLeastOnce);
        MqttRetainResult nothingToClear = router.Retain(topic, [], MqttQoS.AtLeastOnce);
        MqttRetainResult withLifetime = router.Retain(topic, s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(10));
        clock.Advance(TimeSpan.FromSeconds(10));
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce);
        MqttRetainResult again = router.Retain(topic, s_hi, MqttQoS.AtMostOnce);
        MqttRetainResult expiredAlready = router.Retain(topic, s_yo, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(-1));
        Action noTopic = () => router.Retain(default, s_hi, MqttQoS.AtMostOnce);
        Action noSuchQoS = () => router.Retain(topic, s_hi, (MqttQoS)3);

        // Assert
        stored.ShouldBe(MqttRetainResult.Stored);
        unchanged.ShouldBe(MqttRetainResult.Unchanged);
        cleared.ShouldBe(MqttRetainResult.Cleared);
        nothingToClear.ShouldBe(MqttRetainResult.Unchanged);
        withLifetime.ShouldBe(MqttRetainResult.Stored);
        link.TakeWritten().ShouldBeEmpty();
        again.ShouldBe(MqttRetainResult.Stored);
        expiredAlready.ShouldBe(MqttRetainResult.Cleared);
        noTopic.ShouldThrow<ArgumentException>().ParamName.ShouldBe("topic");
        noSuchQoS.ShouldThrow<ArgumentException>().ParamName.ShouldBe("qos");
        router.RetainedCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a subscribe the router does not add sends no retained message: a filter with a wildcard that
    /// would match the topic, and a connection that has ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Subscribe_NotAdded_SendsNoRetainedMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        (TestConnection endedLink, MqttWireConnection ended) = Open(harness, "c2");
        router.Retain(Retained(s_hi));

        // A DISCONNECT with the reason code "normal disconnection" ends the second connection.
        endedLink.Deliver(Hex.Parse("E0 00"));
        await endedLink.RunEnded();
        endedLink.TakeWritten();

        // Act
        bool wildcard = router.Subscribe(connection, "a/+", new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        bool afterTheEnd = router.Subscribe(ended, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        wildcard.ShouldBeFalse();
        afterTheEnd.ShouldBeFalse();
        link.TakeWritten().ShouldBeEmpty();
        endedLink.TakeWritten().ShouldBeEmpty();
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a topic of characters outside ASCII finds its retained message by its bytes, and that a topic
    /// that differs in case has none.
    /// </summary>
    [Fact]
    public void Subscribe_NonAsciiTopic_FindsItsMessageByItsBytes()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        byte[] topic = Encoding.UTF8.GetBytes("GRÖSSE/日本/😀");
        router.Retain(new MqttPublish(topic, s_hi, MqttQoS.AtMostOnce, retain: true));

        // Act
        router.Subscribe(connection, "größe/日本/😀", MqttQoS.AtMostOnce);
        byte[] otherCase = link.TakeWritten();
        router.Subscribe(connection, "GRÖSSE/日本/😀", MqttQoS.AtMostOnce);

        // Assert
        otherCase.ShouldBeEmpty();
        link.TakeWritten().ShouldBe(
            Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, topic, packetIdentifier: 0, [], s_hi)));
    }

    /// <summary>
    /// Proves the whole path through a handler: a client's PUBLISH with the retain flag is kept, and a second
    /// client's SUBSCRIBE is answered with the retained message and the SUBACK.
    /// </summary>
    [Fact]
    public void Handler_RetainedPublishThenSubscribe_SendsTheMessageToTheSubscriber()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        UseRouter(harness, router);
        TestConnection publisher = harness.Connect("c1");
        TestConnection subscriber = harness.Connect("c2");

        // Act
        publisher.Deliver(Hex.Parse("31 08 00 03 61 2F 62 00 68 69"));
        subscriber.Deliver(ServerPackets.Subscribe);

        // Assert: the retained message is written inside OnSubscribe, before the SUBACK (MQTT 5, 3.8.4).
        subscriber.TakeWritten().ShouldBe(
            [.. Flagged(ServerPackets.Delivery(s_hi)), .. ServerPackets.SubAckGrantedQoS1]);
        publisher.TakeWritten().ShouldBeEmpty();
        router.RetainedCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves what a replacement that does not fit does when the host refuses on
    /// <see cref="MqttRetainResult.Full"/>: the publisher is told so in the form its QoS has, a subscriber that was
    /// there is sent nothing, and a subscriber that comes afterwards is sent the message that was kept.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the publish that does not fit.
    /// </param>
    /// <param name="answer">
    /// What the publisher is written.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, "")]
    [InlineData(MqttQoS.AtLeastOnce, "40 03 00 01 97")]
    [InlineData(MqttQoS.ExactlyOnce, "50 03 00 01 97")]
    public void Handler_ReplacementThatDoesNotFit_IsRefusedAndTheKeptMessageStays(MqttQoS qos, string answer)
    {
        // Arrange: room for the topic "a/b" and two bytes of payload.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { MaxRetainedBytes = 3 + 2 });
        UseRouter(harness, router);
        TestConnection publisher = harness.Connect("c1");
        TestConnection there = harness.Connect("c2");
        TestConnection later = harness.Connect("c3");
        publisher.Deliver(Hex.Parse("31 08 00 03 61 2F 62 00 68 69"));

        // Retain Handling 2: the subscriber that is there gets no retained message of its own.
        there.Deliver(ServerPackets.BuildSubscribe(packetIdentifier: 1, properties: [], [("a/b", (byte)0x21)]));
        there.TakeWritten();

        // Act
        publisher.Deliver(Flagged(ServerPackets.BuildPublish(qos, "a/b"u8, packetIdentifier: 1, properties: [],
            payload: "hello"u8)));
        later.Deliver(ServerPackets.Subscribe);

        // Assert
        publisher.TakeWritten().ShouldBe(Hex.Parse(answer));
        there.TakeWritten().ShouldBeEmpty();
        later.TakeWritten().ShouldBe(
            [.. Flagged(ServerPackets.Delivery(s_hi)), .. ServerPackets.SubAckGrantedQoS1]);
        router.RetainedBytes.ShouldBe(3 + 2);
    }

    /// <summary>
    /// Proves that a new subscription is sent the retained message before the subscription is there: a publish made
    /// from inside the write of the retained message is taken by nobody, so no publish can come before the retained
    /// message, and a publish made after the subscribe has returned reaches the subscriber.
    /// </summary>
    [Fact]
    public void Subscribe_NewSubscription_IsSentTheRetainedMessageBeforeItIsThere()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        int takenInside = -1;
        link.Link.Writing = _ =>
        {
            if (takenInside < 0)
            {
                takenInside = router.Publish(Plain("m1"u8));
            }
        };

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        int takenAfter = router.Publish(Plain("m2"u8));

        // Assert
        takenInside.ShouldBe(0);
        takenAfter.ShouldBe(1);
        link.TakeWritten().ShouldBe([.. Flagged(ServerPackets.Delivery(s_hi)), .. ServerPackets.Delivery("m2"u8)]);
    }

    /// <summary>
    /// Proves that a message stored while a subscribe runs is sent too: the store is read again once the
    /// subscription is there. The second message is retained from inside the write of the first, when its publish
    /// would find no subscription yet.
    /// </summary>
    [Fact]
    public void Subscribe_MessageStoredWhileItRuns_IsSentToo()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained(s_hi));
        bool stored = false;
        link.Link.Writing = _ =>
        {
            if (!stored)
            {
                stored = true;
                router.Retain(Retained(s_yo));
                router.Publish(Retained(s_yo));
            }
        };

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        link.TakeWritten().ShouldBe([.. Flagged(ServerPackets.Delivery(s_hi)), .. Flagged(ServerPackets.Delivery(s_yo))]);
    }

    /// <summary>
    /// Proves the bound on what one subscribe sends: a topic whose retained message is replaced from inside every
    /// write of a retained message, so that each read of the store finds another one, is sent 8 messages and no more,
    /// and the subscribe returns.
    /// </summary>
    [Fact]
    public void Subscribe_TopicThatChangesWithoutPause_SendsAtMostEightRetainedMessages()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Retain(Retained("m0"u8));
        int writes = 0;
        link.Link.Writing = _ =>
        {
            // Every write of a retained message is answered with another message for the topic.
            writes++;
            router.Retain(Retained([(byte)'m', (byte)('0' + writes)]));
        };

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        writes.ShouldBe(8);
        byte[] written = link.TakeWritten();
        written.Length.ShouldBe(8 * ServerPackets.Delivery("m0"u8).Length);
        written.AsSpan(0, 10).ToArray().ShouldBe(Flagged(ServerPackets.Delivery("m0"u8)));
        written.AsSpan(70, 10).ToArray().ShouldBe(Flagged(ServerPackets.Delivery("m7"u8)));
    }

    /// <summary>
    /// Proves that a subscription that was there is sent the retained message again when it subscribes with
    /// <see cref="MqttRetainHandling.SendOnSubscribe"/>, behind a publish it got before, as MQTT asks (3.8.4-4).
    /// </summary>
    [Fact]
    public void Subscribe_SubscriptionThatWasThere_IsSentTheRetainedMessageBehindItsPublishes()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
        router.Retain(Retained(s_hi));
        router.Publish(Retained(s_hi));
        router.Publish(Plain(s_yo));

        // Act
        router.Subscribe(connection, Topic, new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_yo), .. Flagged(ServerPackets.Delivery(s_hi)),
        ]);
    }

    /// <summary>
    /// Sends "hi" to <see cref="Topic"/> through one of the router's two publishes.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="publisher">
    /// The connection that publishes.
    /// </param>
    /// <param name="fromPublisher">
    /// Whether <see cref="MqttTopicRouter.PublishFrom"/> is used.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the publish.
    /// </param>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    private static int Send(MqttTopicRouter router, MqttWireConnection publisher, bool fromPublisher, bool retain)
    {
        MqttPublish publish = new("a/b"u8, s_hi, MqttQoS.AtMostOnce, retain);
        return fromPublisher ? router.PublishFrom(publisher, publish) : router.Publish(publish);
    }

    /// <summary>
    /// Makes a harness's handler a host that keeps its subscriptions and its retained messages in a router, as the
    /// design's example does: it refuses a publish the store has no room for, and sends on what it accepts.
    /// </summary>
    /// <param name="harness">
    /// The harness, before any connection is opened.
    /// </param>
    /// <param name="router">
    /// The router.
    /// </param>
    private static void UseRouter(ServerHarness harness, MqttTopicRouter router)
    {
        harness.Handler.Subscribe = (connection, filter, options) => router.Subscribe(connection, filter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.Refuse(MqttReasonCode.WildcardSubscriptionsNotSupported);
        harness.Handler.Unsubscribe = (connection, filter) => router.Unsubscribe(connection, filter);
        harness.Handler.Publish = (connection, in publish) =>
        {
            if (router.Retain(publish) == MqttRetainResult.Full)
            {
                return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded);
            }

            router.PublishFrom(connection, publish);
            return MqttPublishResult.Accepted;
        };
        harness.Handler.Closed = (connection, _) => router.Remove(connection);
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
    /// Builds a message a client published to <see cref="Topic"/> with the retain flag.
    /// </summary>
    /// <param name="payload">
    /// The payload; empty for the publish that removes a retained message.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <returns>
    /// The message, a view of <paramref name="payload"/>.
    /// </returns>
    private static MqttPublish Retained(ReadOnlySpan<byte> payload, MqttQoS qos = MqttQoS.AtMostOnce) =>
        new("a/b"u8, payload, qos, retain: true);

    /// <summary>
    /// Builds a QoS 0 message a client published to a topic with the retain flag.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <returns>
    /// The message, a view of its arguments.
    /// </returns>
    private static MqttPublish RetainedTo(ReadOnlySpan<byte> topic, ReadOnlySpan<byte> payload) =>
        new(topic, payload, MqttQoS.AtMostOnce, retain: true);

    /// <summary>
    /// Builds a QoS 0 message a client published to <see cref="Topic"/> without the retain flag.
    /// </summary>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <returns>
    /// The message, a view of <paramref name="payload"/>.
    /// </returns>
    private static MqttPublish Plain(ReadOnlySpan<byte> payload) =>
        new("a/b"u8, payload, MqttQoS.AtMostOnce, retain: false);

    /// <summary>
    /// Builds a QoS 0 message a client published to <see cref="Topic"/> with the retain flag and a Message Expiry
    /// Interval, as the server hands it to a host: decoded from the packet's bytes.
    /// </summary>
    /// <param name="seconds">
    /// The Message Expiry Interval.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <returns>
    /// The message, a view of a packet built for it.
    /// </returns>
    private static MqttPublish Expiring(byte seconds, ReadOnlySpan<byte> payload) =>
        Decode(Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0,
            properties: [0x02, 0x00, 0x00, 0x00, seconds], payload)));

    /// <summary>
    /// Builds a retained publish to <see cref="Topic"/> of "hi" at QoS 0 with the given properties, as the server
    /// hands it to a host: decoded from the packet's bytes.
    /// </summary>
    /// <param name="properties">
    /// The properties' bytes, without their length.
    /// </param>
    /// <returns>
    /// The message, a view of a packet built for it.
    /// </returns>
    private static MqttPublish WithProperties(ReadOnlySpan<byte> properties) =>
        Decode(Flagged(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0, properties,
            "hi"u8)));

    /// <summary>
    /// Decodes a PUBLISH a client sent into the message a host is handed.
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

    /// <summary>
    /// Sets the retain flag of a PUBLISH.
    /// </summary>
    /// <param name="packet">
    /// The packet, which is changed.
    /// </param>
    /// <returns>
    /// <paramref name="packet"/>.
    /// </returns>
    private static byte[] Flagged(byte[] packet)
    {
        packet[0] |= 0x01;
        return packet;
    }
}
