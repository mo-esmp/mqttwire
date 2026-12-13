using MqttWire.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests receiving at QoS 0, 1 and 2: what is handed to <c>OnMessage</c>, the acknowledgements the client sends,
/// and the faults of the server's packets that end the connection.
/// </summary>
public sealed class ReceiveTests
{
    /// <summary>
    /// A message as the handler saw it, copied out of the receive buffer.
    /// </summary>
    /// <param name="Topic">
    /// The topic.
    /// </param>
    /// <param name="Payload">
    /// The payload.
    /// </param>
    /// <param name="QoS">
    /// The QoS.
    /// </param>
    private readonly record struct Received(string Topic, string Payload, MqttQoS QoS);

    /// <summary>
    /// Proves a QoS 0 PUBLISH is handed on with its topic and an empty payload, and nothing is written.
    /// </summary>
    [Fact]
    public async Task Read_PublishQoS0_HandsOnTopicAndPayload()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(KnownPackets.PublishQoS0);

        // Assert
        received.ShouldBe([new Received("t", string.Empty, MqttQoS.AtMostOnce)]);
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a PUBLISH is handed on with its Message Expiry Interval: the seconds the packet carries, and none for a
    /// packet without the property.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PublishWithMessageExpiryInterval_HandsOnTheInterval()
    {
        // Arrange
        List<TimeSpan?> seen = [];
        ClientHarness harness = ClientHarness.Create(onMessage: (in message) => seen.Add(message.MessageExpiryInterval));
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        // Topic "a/b", property 0x02 (the Message Expiry Interval) of 90 seconds, payload "hi"; then no property.
        harness.Link.Deliver(Hex.Parse("30 0D 00 03 61 2F 62 05 02 00 00 00 5A 68 69"));
        harness.Link.Deliver(Hex.Parse("30 08 00 03 61 2F 62 00 68 69"));

        // Assert
        seen.ShouldBe([TimeSpan.FromSeconds(90), null]);
    }

    /// <summary>
    /// Proves that the handler reads each property of a PUBLISH as it was sent: the Payload Format Indicator, the
    /// Content Type and Response Topic as bytes and as strings, the Correlation Data, and the user properties in
    /// order, a repeated name included.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PublishWithEveryProperty_HandsOnEachProperty()
    {
        // Arrange
        List<string> seen = [];
        List<MqttWireUserProperty> userProperties = [];
        ClientHarness harness = ClientHarness.Create(onMessage: (in message) =>
        {
            seen.Add(message.PayloadFormat.ToString());
            seen.Add(System.Text.Encoding.UTF8.GetString(message.ContentType));
            seen.Add(message.GetContentType()!);
            seen.Add(System.Text.Encoding.UTF8.GetString(message.ResponseTopic));
            seen.Add(message.GetResponseTopic()!);
            seen.Add(Convert.ToHexString(message.CorrelationData));
            foreach (MqttUtf8UserProperty property in message.UserProperties)
            {
                seen.Add(property.GetName() + "=" + property.GetValue());
                userProperties.Add(property.ToUserProperty());
            }
        });
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        // Topic "a/b"; Payload Format Indicator 1, Content Type "text", Response Topic "r/1", Correlation Data 01 02,
        // user properties k=v, k=w and n=""; payload "hi".
        harness.Link.Deliver(Hex.Parse(
            "30 30 00 03 61 2F 62 28 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
            + "26 00 01 6B 00 01 76 26 00 01 6B 00 01 77 26 00 01 6E 00 00 68 69"));

        // Assert
        seen.ShouldBe(["Utf8", "text", "text", "r/1", "r/1", "0102", "k=v", "k=w", "n="]);
        userProperties.ShouldBe([new("k", "v"), new("k", "w"), new("n", string.Empty)]);
    }

    /// <summary>
    /// Proves that a PUBLISH without properties reads none: the format unspecified, every span empty, every string
    /// <see langword="null"/> and no user property; and that an empty Content Type reads empty as bytes and "" as a
    /// string.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PublishWithoutProperties_ReadsEmptyAndNull()
    {
        // Arrange
        List<string> seen = [];
        ClientHarness harness = ClientHarness.Create(onMessage: (in message) =>
        {
            int userProperties = 0;
            foreach (MqttUtf8UserProperty property in message.UserProperties)
            {
                userProperties += property.Name.Length + 1;
            }

            seen.Add(string.Join(
                '|',
                message.PayloadFormat,
                message.ContentType.Length,
                message.GetContentType() ?? "null",
                message.ResponseTopic.Length,
                message.GetResponseTopic() ?? "null",
                message.CorrelationData.Length,
                userProperties));
        });
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        // Topic "a/b" and payload "hi": with no property, then with a Content Type of zero bytes.
        harness.Link.Deliver(Hex.Parse("30 08 00 03 61 2F 62 00 68 69"));
        harness.Link.Deliver(Hex.Parse("30 0B 00 03 61 2F 62 03 03 00 00 68 69"));

        // Assert
        seen.ShouldBe(["Unspecified|0|null|0|null|0|0", "Unspecified|0||0|null|0|0"]);
    }

    /// <summary>
    /// Proves that the handler reads the subscription identifiers of a PUBLISH in the order they were sent: one,
    /// two different ones, the same one twice, none, and the largest one between other properties.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PublishWithSubscriptionIdentifiers_HandsOnEachInOrder()
    {
        // Arrange
        List<string> seen = [];
        ClientHarness harness = ClientHarness.Create(onMessage: (in message) =>
        {
            List<uint> identifiers = [];
            foreach (uint identifier in message.SubscriptionIdentifiers)
            {
                identifiers.Add(identifier);
            }

            // A second walk starts again from the first one.
            foreach (uint identifier in message.SubscriptionIdentifiers)
            {
                identifiers.Remove(identifier).ShouldBeTrue();
                identifiers.Add(identifier);
            }

            seen.Add(string.Join(',', identifiers));
        });
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        // Topic "a/b" and payload "hi": the identifier 7; 7 and 12; 7 twice; no property; and a Content Type "text",
        // the identifier 268,435,455 and the user property k=v.
        harness.Link.Deliver(Hex.Parse("30 0A 00 03 61 2F 62 02 0B 07 68 69"));
        harness.Link.Deliver(Hex.Parse("30 0C 00 03 61 2F 62 04 0B 07 0B 0C 68 69"));
        harness.Link.Deliver(Hex.Parse("30 0C 00 03 61 2F 62 04 0B 07 0B 07 68 69"));
        harness.Link.Deliver(Hex.Parse("30 08 00 03 61 2F 62 00 68 69"));
        harness.Link.Deliver(Hex.Parse(
            "30 1B 00 03 61 2F 62 13 03 00 04 74 65 78 74 0B FF FF FF 7F 26 00 01 6B 00 01 76 68 69"));

        // Assert
        seen.ShouldBe(["7", "7,12", "7,7", string.Empty, "268435455"]);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 1 PUBLISH is handed on, then answered with PUBACK.
    /// </summary>
    [Fact]
    public async Task Read_PublishQoS1_HandsOnThenSendsPubAck()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(KnownPackets.PublishQoS1);

        // Assert
        received.ShouldBe([new Received("a/b", "hi", MqttQoS.AtLeastOnce)]);
        harness.NextPacket().ShouldBe(KnownPackets.PubAck);
    }

    /// <summary>
    /// Proves a QoS 2 PUBLISH is handed on once and answered with PUBREC.
    /// </summary>
    [Fact]
    public async Task Read_PublishQoS2_HandsOnOnceAndSendsPubRec()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7);

        // Assert
        received.ShouldBe([new Received("a/b", "hi", MqttQoS.ExactlyOnce)]);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
    }

    /// <summary>
    /// Proves a QoS 2 PUBLISH repeated before its PUBREL, with DUP and without, is answered with PUBREC each time
    /// and handed on only once.
    /// </summary>
    [Fact]
    public async Task Read_PublishQoS2Repeated_AnswersPubRecWithoutHandingOnAgain()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7);
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7Dup);
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7);

        // Assert
        received.Count.ShouldBe(1);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
    }

    /// <summary>
    /// Proves a PUBREL for a remembered identifier is answered with PUBCOMP and forgets it, so a PUBLISH that
    /// reuses the identifier is handed on again.
    /// </summary>
    [Fact]
    public async Task Read_PubRelForRemembered_SendsPubCompAndForgets()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PubRel7);
        byte[] pubComp = harness.NextPacket();
        harness.Link.Deliver(ClientPackets.PublishQoS2Id7);

        // Assert
        pubComp.ShouldBe(ClientPackets.PubComp7);
        received.Count.ShouldBe(2);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
    }

    /// <summary>
    /// Proves a PUBREL for an identifier the client does not remember is answered with PUBCOMP 0x92.
    /// </summary>
    [Fact]
    public async Task Read_PubRelForUnknown_SendsPubCompNotFound()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync([]);

        // Act
        harness.Link.Deliver(ClientPackets.PubRel7);

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.PubCompNotFound7);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a PUBLISH with a Topic Alias, which the client never allowed, ends the connection with DISCONNECT
    /// 0x94 and is not handed on.
    /// </summary>
    [Fact]
    public async Task Read_PublishWithTopicAlias_SendsDisconnect94()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(ClientPackets.PublishWithTopicAlias);
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectTopicAliasInvalid);
        received.ShouldBeEmpty();
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.TopicAliasInvalid, null, null)]);
    }

    /// <summary>
    /// Proves the 1,025th unreleased QoS 2 identifier ends the connection with DISCONNECT 0x93, while the first
    /// 1,024 are each answered with PUBREC.
    /// </summary>
    [Fact]
    public async Task Read_1025UnreleasedQoS2_SendsDisconnect93()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        for (int id = 1; id <= ClientLimits.MaxIncomingQoS2; id++)
        {
            harness.Link.Deliver(PublishQoS2(id));
            harness.NextPacket();
        }

        harness.Link.Deliver(PublishQoS2(ClientLimits.MaxIncomingQoS2 + 1));
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();

        // Assert
        received.Count.ShouldBe(ClientLimits.MaxIncomingQoS2);
        disconnect.ShouldBe(ClientPackets.DisconnectReceiveMaximumExceeded);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ReceiveMaximumExceeded, null, null)]);
    }

    /// <summary>
    /// Proves a new QoS 1 PUBLISH while 1,024 QoS 2 messages wait for PUBREL ends the connection with DISCONNECT
    /// 0x93 before it is handed on: every place in the announced Receive Maximum is taken.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_QoS1WhileReceiveMaximumIsFull_SendsDisconnect93()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);
        for (int id = 1; id <= ClientLimits.MaxIncomingQoS2; id++)
        {
            harness.Link.Deliver(PublishQoS2(id));
            harness.NextPacket();
        }

        // Act
        harness.Link.Deliver(PublishQoS1(ClientLimits.MaxIncomingQoS2 + 1));
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();

        // Assert
        received.Count.ShouldBe(ClientLimits.MaxIncomingQoS2);
        disconnect.ShouldBe(ClientPackets.DisconnectReceiveMaximumExceeded);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ReceiveMaximumExceeded, null, null)]);
    }

    /// <summary>
    /// Proves a repeated QoS 2 PUBLISH while the Receive Maximum is full is still answered with PUBREC and not
    /// handed on again: a repeat takes no new place.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_RepeatedQoS2WhileReceiveMaximumIsFull_AnswersPubRec()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);
        for (int id = 1; id <= ClientLimits.MaxIncomingQoS2; id++)
        {
            harness.Link.Deliver(PublishQoS2(id));
            harness.NextPacket();
        }

        // Act
        harness.Link.Deliver(PublishQoS2(1));

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.PubRec1);
        received.Count.ShouldBe(ClientLimits.MaxIncomingQoS2);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a PUBACK the server's Maximum Packet Size of 3 does not allow is not sent: the connection ends as
    /// <see cref="MqttClientCloseReason.ProtocolError"/> with 0x95, packet too large, and the link is aborted
    /// without a DISCONNECT.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubAckOverServerMaximumPacketSize_EndsWithoutSendingIt()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create();
        await harness.ConnectAsync(ClientPackets.ConnAckMaximumPacketSize3);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PublishQoS1);

        // Assert
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Client.IsConnected.ShouldBeFalse();
        harness.Link.IsAborted.ShouldBeTrue();
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.PacketTooLarge, null, null)]);
    }

    /// <summary>
    /// Proves a PUBLISH cut at any byte, however the link splits it, is handed on as the same message.
    /// </summary>
    [Fact]
    public async Task Read_PublishSplitAtEveryByte_HandsOnTheSameMessage()
    {
        // Arrange
        byte[] packet = KnownPackets.PublishTwoByteLength;
        string payload = new('x', 128);

        for (int cut = 1; cut < packet.Length; cut++)
        {
            List<Received> received = [];
            ClientHarness harness = await ConnectAsync(received);

            // Act
            harness.Link.Deliver(packet.AsSpan(0, cut));
            bool handedOnEarly = received.Count != 0;
            harness.Link.Deliver(packet.AsSpan(cut));

            // Assert
            handedOnEarly.ShouldBeFalse();
            received.ShouldBe([new Received("a/b", payload, MqttQoS.AtLeastOnce)]);
            harness.NextPacket().ShouldBe(KnownPackets.PubAck);
        }
    }

    /// <summary>
    /// Proves several PUBLISHes arriving in one read are each handed on, in order, with their acknowledgements in
    /// the same order.
    /// </summary>
    [Fact]
    public async Task Read_SeveralPacketsInOneRead_HandsOnEachInOrder()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);
        byte[] together = [.. KnownPackets.PublishQoS0, .. KnownPackets.PublishQoS1, .. ClientPackets.PublishQoS2Id7];

        // Act
        harness.Link.Deliver(together);

        // Assert
        received.ShouldBe(
        [
            new Received("t", string.Empty, MqttQoS.AtMostOnce),
            new Received("a/b", "hi", MqttQoS.AtLeastOnce),
            new Received("a/b", "hi", MqttQoS.ExactlyOnce),
        ]);
        harness.NextPacket().ShouldBe(KnownPackets.PubAck);
        harness.NextPacket().ShouldBe(ClientPackets.PubRec7);
    }

    /// <summary>
    /// Proves the payload a handler sees lies inside the pooled receive buffer, so no copy is made.
    /// </summary>
    [Fact]
    public async Task Read_PayloadInOneBuffer_IsAViewNotACopy()
    {
        // Arrange
        CountingPool pool = new();
        bool payloadIsView = false;
        bool topicIsView = false;
        ClientHarness harness = ClientHarness.Create(
            pool: pool,
            onMessage: (in message) =>
            {
                payloadIsView = pool.IsViewIntoRentedBuffer(message.Payload);
                topicIsView = pool.IsViewIntoRentedBuffer(message.Topic);
            });
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(KnownPackets.PublishQoS1);

        // Assert
        payloadIsView.ShouldBeTrue();
        topicIsView.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an <c>OnMessage</c> that throws ends the connection with DISCONNECT 0x83, reports the exception, and
    /// leaves the message without a PUBACK.
    /// </summary>
    [Fact]
    public async Task Read_OnMessageThrows_SendsDisconnect83AndNoPubAck()
    {
        // Arrange
        InvalidOperationException thrown = new("handler failed");
        ClientHarness harness = ClientHarness.Create(onMessage: (in _) => throw thrown);
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(KnownPackets.PublishQoS1);
        byte[] first = harness.NextPacket();
        byte[] rest = harness.Link.TakeWritten();
        harness.Link.EndFromPeer();

        // Assert
        first.ShouldBe(ClientPackets.DisconnectImplementationSpecific);
        rest.ShouldBeEmpty();
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.MessageHandlerThrew, MqttReasonCode.ImplementationSpecificError, null, thrown)]);
    }

    /// <summary>
    /// Proves an <c>OnMessage</c> that publishes at QoS 1 on the same client and does not await it cannot block
    /// the read loop, and that the publish completes when its PUBACK arrives.
    /// </summary>
    [Fact]
    public async Task Read_OnMessagePublishesQoS1_DoesNotDeadlock()
    {
        // Arrange
        MqttWireClient? client = null;
        List<ValueTask<MqttRequestResult>> publishes = [];
        ClientHarness harness = ClientHarness.Create(
            onMessage: (in _) =>
            {
                if (client is not null)
                {
                    publishes.Add(client.PublishAsync("a/b", "hi"u8.ToArray(), MqttQoS.AtLeastOnce));
                }
            });
        client = harness.Client;
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(KnownPackets.PublishQoS1);
        byte[] publish = harness.NextPacket();
        byte[] pubAck = harness.NextPacket();
        harness.Link.Deliver(ClientPackets.PubAck1);
        MqttRequestResult result = await publishes[0];

        // Assert
        publish.ShouldBe(ClientPackets.PublishQoS1);
        pubAck.ShouldBe(KnownPackets.PubAck);
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
    }

    /// <summary>
    /// Proves a topic that is not valid UTF-8 ends the connection with DISCONNECT 0x81.
    /// </summary>
    [Fact]
    public async Task Read_TopicNotValidUtf8_SendsDisconnect81()
    {
        // Arrange
        List<Received> received = [];
        ClientHarness harness = await ConnectAsync(received);

        // Act
        harness.Link.Deliver(ClientPackets.PublishTopicNotUtf8);
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectMalformedPacket);
        received.ShouldBeEmpty();
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.MalformedPacket, null, null)]);
    }

    /// <summary>
    /// Proves the table of unreleased identifiers refuses a duplicate and a new one when full, and forgets what it
    /// is told to.
    /// </summary>
    [Fact]
    public void TryAdd_DuplicateOrFull_ReturnsFalseAndKeepsTheCount()
    {
        // Arrange
        IncomingQoS2 table = new();

        // Act
        bool first = table.TryAdd(7);
        bool duplicate = table.TryAdd(7);
        bool removed = table.Remove(7);
        bool removedAgain = table.Remove(7);
        for (ushort id = 1; id <= ClientLimits.MaxIncomingQoS2; id++)
        {
            table.TryAdd(id);
        }

        bool overflow = table.TryAdd(ClientLimits.MaxIncomingQoS2 + 1);

        // Assert
        first.ShouldBeTrue();
        duplicate.ShouldBeFalse();
        removed.ShouldBeTrue();
        removedAgain.ShouldBeFalse();
        overflow.ShouldBeFalse();
        table.Count.ShouldBe(ClientLimits.MaxIncomingQoS2);
    }

    /// <summary>
    /// Builds a QoS 1 PUBLISH to "a/b" with payload "hi" and the given packet identifier.
    /// </summary>
    /// <param name="id">
    /// The packet identifier.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] PublishQoS1(int id) => [0x32, 0x0A, 0x00, 0x03, 0x61, 0x2F, 0x62, (byte)(id >> 8), (byte)id, 0x00, 0x68, 0x69];

    /// <summary>
    /// Builds a PUBLISH at QoS 2 with topic "a/b", payload "hi" and the given identifier.
    /// </summary>
    /// <param name="id">
    /// The packet identifier.
    /// </param>
    /// <returns>
    /// The packet's bytes.
    /// </returns>
    private static byte[] PublishQoS2(int id) => [0x34, 0x0A, 0x00, 0x03, 0x61, 0x2F, 0x62, (byte)(id >> 8), (byte)id, 0x00, 0x68, 0x69];

    /// <summary>
    /// Creates a client whose handler copies each message into a list, and connects it, taking the CONNECT it
    /// wrote.
    /// </summary>
    /// <param name="received">
    /// Where the handler records what it saw.
    /// </param>
    /// <returns>
    /// The harness around the connected client.
    /// </returns>
    private static async Task<ClientHarness> ConnectAsync(List<Received> received)
    {
        ClientHarness harness = ClientHarness.Create(
            onMessage: (in message) => received.Add(new Received(message.GetTopic(), System.Text.Encoding.UTF8.GetString(message.Payload), message.QoS)));
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.NextPacket();
        return harness;
    }
}
