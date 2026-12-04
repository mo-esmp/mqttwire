using MqttWire.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests publishing from the client at QoS 0, 1 and 2: what is written, when the request completes, the server's
/// limits, the order of the writes, and the acknowledgements the read loop handles.
/// </summary>
public sealed class PublishTests
{
    /// <summary>
    /// The payload of the known publish packets, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Topics a caller cannot publish to: empty, a single-level wildcard, a multi-level wildcard, U+0000, an
    /// unpaired surrogate, and 65,536 UTF-8 bytes.
    /// </summary>
    private static readonly string[] s_topicsThatCannotBeSent =
    [
        string.Empty,
        "a/+",
        "a/#",
        "a\0b",
        "a\uD800",
        new('a', 65_536),
    ];

    /// <summary>
    /// Proves a QoS 0 publish writes its packet and completes at once with success.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS0_WritesThePacketAndCompletesAtOnce()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
        bool completedAtOnce = publish.IsCompleted;
        MqttRequestResult result = await publish;

        // Assert
        completedAtOnce.ShouldBeTrue();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a QoS 1 publish stays pending until its PUBACK, then completes with the PUBACK's reason code.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS1_CompletesOnPubAck()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        byte[] written = harness.NextPacket();
        bool completedBeforePubAck = publish.IsCompleted;

        // Act
        harness.Link.Deliver(ClientPackets.PubAck1);
        MqttRequestResult result = await publish;

        // Assert
        written.ShouldBe(ClientPackets.PublishQoS1);
        completedBeforePubAck.ShouldBeFalse();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
        result.IsSuccess.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 1 publish the server refuses in its PUBACK completes with the server's code and is not a
    /// success.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS1Refused_CompletesWithTheServersCode()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("40 03 00 01 97"));
        MqttRequestResult result = await publish;

        // Assert
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.QuotaExceeded));
        result.IsSuccess.ShouldBeFalse();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 2 publish answers the PUBREC with PUBREL, stays pending, and completes on the PUBCOMP.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS2_SendsPubRelOnPubRecAndCompletesOnPubComp()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        byte[] written = harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PubRec1);
        byte[] pubRel = harness.NextPacket();
        bool completedBeforePubComp = publish.IsCompleted;
        harness.Link.Deliver(ClientPackets.PubComp1);
        MqttRequestResult result = await publish;

        // Assert
        written.ShouldBe(ClientPackets.PublishQoS2);
        pubRel.ShouldBe(ClientPackets.PubRel1);
        completedBeforePubComp.ShouldBeFalse();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
        harness.Link.TakeWritten().ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a QoS 2 publish refused at PUBREC completes with the PUBREC's code and sends no PUBREL.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS2RefusedAtPubRec_CompletesWithoutPubRel()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("50 03 00 01 97"));
        MqttRequestResult result = await publish;

        // Assert
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.QuotaExceeded));
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that with the server's Receive Maximum of 2 reached, a third QoS 1 publish fails at once and sends
    /// nothing, while a QoS 0 publish still goes out.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_ReceiveMaximumOfTwoReached_FailsAtOnceAndSendsNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckReceiveMaximum2);
        ValueTask<MqttRequestResult> first = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        ValueTask<MqttRequestResult> second = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        byte[] firstWritten = harness.NextPacket();
        byte[] secondWritten = harness.NextPacket();

        // Act
        ValueTask<MqttRequestResult> third = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        bool thirdCompletedAtOnce = third.IsCompleted;
        MqttRequestResult thirdResult = await third;
        byte[] writtenAfterTheThird = harness.Link.TakeWritten();
        MqttRequestResult qos0Result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);

        // Assert
        firstWritten.ShouldBe(ClientPackets.PublishQoS1);
        secondWritten.ShouldBe(Hex.Parse("32 0A 00 03 61 2F 62 00 02 00 68 69"));
        first.IsCompleted.ShouldBeFalse();
        second.IsCompleted.ShouldBeFalse();
        thirdCompletedAtOnce.ShouldBeTrue();
        thirdResult.Status.ShouldBe(MqttRequestStatus.ReceiveMaximumReached);
        writtenAfterTheThird.ShouldBeEmpty();
        qos0Result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
    }

    /// <summary>
    /// Proves a PUBACK frees its publish slot, so a publish that the Receive Maximum held back can be sent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_AfterAPubAckFreesASlot_SendsThePublish()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckReceiveMaximum2);
        ValueTask<MqttRequestResult> first = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        harness.NextPacket();
        harness.NextPacket();
        harness.Link.Deliver(ClientPackets.PubAck1);
        await first;

        // Act
        ValueTask<MqttRequestResult> third = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        third.IsCompleted.ShouldBeFalse();
        harness.NextPacket().ShouldBe(Hex.Parse("32 0A 00 03 61 2F 62 00 03 00 68 69"));
    }

    /// <summary>
    /// Proves a server Receive Maximum above 1,024 is capped at 1,024: the 1,025th unacknowledged QoS 1 publish
    /// fails at once and is not written.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_ReceiveMaximumOver1024_Uses1024()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckReceiveMaximum65535);
        int pendingCount = 0;
        for (int i = 0; i < 1024; i++)
        {
            if (!harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce).IsCompleted)
            {
                pendingCount++;
            }
        }

        int writesBefore = harness.Link.WriteCount;

        // Act
        MqttRequestResult result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        pendingCount.ShouldBe(1024);
        result.Status.ShouldBe(MqttRequestStatus.ReceiveMaximumReached);
        harness.Link.WriteCount.ShouldBe(writesBefore);
        writesBefore.ShouldBe(1025);
    }

    /// <summary>
    /// Proves a publish above the server's Maximum QoS fails at once with <see cref="MqttRequestStatus.QoSNotSupported"/>
    /// and sends nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_AboveMaximumQoS_FailsWithQoSNotSupported()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumQoS1);

        // Act
        MqttRequestResult result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.QoSNotSupported);
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a publish one byte over the server's Maximum Packet Size fails at once with
    /// <see cref="MqttRequestStatus.PacketTooLarge"/> and sends nothing, while one of exactly that size goes out.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_OverMaximumPacketSize_FailsWithPacketTooLarge()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumPacketSize32);

        // Act
        MqttRequestResult tooLarge = await harness.Client.PublishAsync("a/b", new byte[23], MqttQoS.AtLeastOnce);
        byte[] writtenAfterTooLarge = harness.Link.TakeWritten();
        ValueTask<MqttRequestResult> fits = harness.Client.PublishAsync("a/b", new byte[22], MqttQoS.AtLeastOnce);

        // Assert
        tooLarge.Status.ShouldBe(MqttRequestStatus.PacketTooLarge);
        writtenAfterTooLarge.ShouldBeEmpty();
        fits.IsCompleted.ShouldBeFalse();
        harness.NextPacket().Length.ShouldBe(32);
    }

    /// <summary>
    /// Proves a publish before the client is connected fails at once with
    /// <see cref="MqttRequestStatus.NotConnected"/> and opens nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_NotConnected_FailsWithNotConnected()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = ClientHarness.Create(pool: pool);

        // Act
        MqttRequestResult result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.NotConnected);
        harness.Connector.Links.ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a publish after the connection has ended fails at once with
    /// <see cref="MqttRequestStatus.NotConnected"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_AfterTheConnectionEnded_FailsWithNotConnected()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Link.EndFromPeer();

        // Act
        MqttRequestResult result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.NotConnected);
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a topic MQTT cannot carry as a topic name throws <see cref="ArgumentException"/> before anything is
    /// written or any packet identifier is used: the next valid QoS 1 publish still gets identifier 1.
    /// </summary>
    /// <param name="index">
    /// The index of the topic in <see cref="s_topicsThatCannotBeSent"/>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task PublishAsync_TopicCannotBeSent_ThrowsAndWritesNothing(int index)
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        string topic = s_topicsThatCannotBeSent[index];

        // Act
        Exception? exception = Record.Exception(() => { _ = harness.Client.PublishAsync(topic, s_hi, MqttQoS.AtLeastOnce); });
        byte[] writtenAfterTheThrow = harness.Link.TakeWritten();
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        ArgumentException argumentException = exception.ShouldBeOfType<ArgumentException>();
        argumentException.ParamName.ShouldBe("topic");
        writtenAfterTheThrow.ShouldBeEmpty();
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS1);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a topic too long to encode on the stack is encoded through a rented buffer, written whole, and its
    /// buffer returned.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_LongTopic_WritesItAndReturnsEveryBuffer()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        string topic = new('t', 300);

        // Act
        await harness.Client.PublishAsync(topic, s_hi, MqttQoS.AtMostOnce);
        byte[] written = harness.NextPacket();

        // Assert
        written.Length.ShouldBe(308);
        written.AsSpan(5, 300).ToArray().ShouldAllBe(b => b == (byte)'t');
        written.AsSpan(305).ToArray().ShouldBe([(byte)0, (byte)'h', (byte)'i']);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a null topic throws <see cref="ArgumentNullException"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_NullTopic_ThrowsArgumentNull()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        Exception? exception = Record.Exception(() => { _ = harness.Client.PublishAsync(null!, s_hi, MqttQoS.AtMostOnce); }); // The null is the point of the test.

        // Assert
        exception.ShouldBeOfType<ArgumentNullException>().ParamName.ShouldBe("topic");
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a QoS above 2 throws <see cref="ArgumentOutOfRangeException"/> and sends nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoSAbove2_ThrowsArgumentOutOfRange()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        Exception? exception = Record.Exception(() => { _ = harness.Client.PublishAsync("a/b", s_hi, (MqttQoS)3); });

        // Assert
        exception.ShouldBeOfType<ArgumentOutOfRangeException>().ParamName.ShouldBe("qos");
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves the payload is copied before <c>PublishAsync</c> returns: changing it while the write is still held
    /// does not change what is sent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_PayloadChangedAfterTheCall_SendsTheOriginalBytes()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        byte[] payload = "hi"u8.ToArray();
        harness.Link.HoldWrites();
        _ = harness.Client.PublishAsync("a/b", payload, MqttQoS.AtMostOnce);

        // Act
        payload[0] = (byte)'X';
        payload[1] = (byte)'Y';
        harness.Link.CompleteHeldWrites();

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
    }

    /// <summary>
    /// Proves publishes made while a write is held go out afterwards in the order of the calls.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_ThreeCallsWhileAWriteIsHeld_WritesInCallOrder()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Link.HoldWrites();
        _ = harness.Client.PublishAsync("a/b", "1"u8.ToArray(), MqttQoS.AtMostOnce);
        _ = harness.Client.PublishAsync("a/b", "2"u8.ToArray(), MqttQoS.AtMostOnce);
        _ = harness.Client.PublishAsync("a/b", "3"u8.ToArray(), MqttQoS.AtMostOnce);
        int writesWhileHeld = harness.Link.WriteCount;

        // Act
        harness.Link.CompleteHeldWrites();
        await harness.Link.WhenWrittenAsync(writesWhileHeld + 3);

        // Assert
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 31"));
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 32"));
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 33"));
    }

    /// <summary>
    /// Proves publishes still waiting for their acknowledgement complete with
    /// <see cref="MqttRequestStatus.ConnectionLost"/> when the connection ends, also one already released with
    /// PUBREL, and every buffer comes back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_ConnectionLostInFlight_CompletesWithConnectionLost()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        ValueTask<MqttRequestResult> qos1 = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        ValueTask<MqttRequestResult> qos2 = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        ValueTask<MqttRequestResult> qos2AfterPubRec = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        harness.Link.Deliver(Hex.Parse("50 02 00 03"));
        harness.NextPacket();
        harness.NextPacket();
        harness.NextPacket();
        byte[] pubRel = harness.NextPacket();

        // Act
        harness.Link.EndFromPeer();
        MqttRequestResult qos1Result = await qos1;
        MqttRequestResult qos2Result = await qos2;
        MqttRequestResult qos2AfterPubRecResult = await qos2AfterPubRec;

        // Assert
        pubRel.ShouldBe(Hex.Parse("62 02 00 03"));
        qos1Result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        qos2Result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        qos2AfterPubRecResult.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ConnectionLost, MqttReasonCode.Success, null, null)]);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a publish whose write fails ends the connection with <see cref="MqttClientCloseReason.WriteFailed"/>,
    /// aborts the link, and completes with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_WriteFails_EndsWithWriteFailed()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        IOException error = new("write failed");
        harness.Link.FailWrites(error);

        // Act
        MqttRequestResult result = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Link.IsAborted.ShouldBeTrue();
        harness.Client.IsConnected.ShouldBeFalse();
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.WriteFailed, MqttReasonCode.Success, null, error)]);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a PUBACK for an identifier not in use is ignored: nothing is written and the connection goes on.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubAckForUnknownIdentifier_IsIgnored()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        harness.Link.Deliver(Hex.Parse("40 02 00 07"));

        // Assert
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Closed.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a PUBCOMP for an identifier not in use is ignored: nothing is written and the connection goes on.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubCompForUnknownIdentifier_IsIgnored()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        harness.Link.Deliver(Hex.Parse("70 02 00 07"));

        // Assert
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Closed.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a PUBREC for an identifier not in use is answered with PUBREL 0x92, packet identifier not found,
    /// and the connection goes on.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubRecForUnknownIdentifier_AnswersPubRelNotFound()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        harness.Link.Deliver(Hex.Parse("50 02 00 07"));

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.PubRelNotFound7);
        harness.Client.IsConnected.ShouldBeTrue();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a PUBREC with a failure code, here 0x80 unspecified error, for an identifier not in use is ignored:
    /// a failed PUBREC ends its exchange, so no PUBREL is written, and the connection goes on.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_FailedPubRecForUnknownIdentifier_IsIgnored()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        harness.Link.Deliver(Hex.Parse("50 03 00 07 80"));

        // Assert
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Closed.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves two PUBRECs that arrive in one read are answered with their PUBRELs in the order they arrived.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_TwoPubRecsInOneRead_SendsPubRelsInOrder()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        harness.NextPacket();
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("50 02 00 02 50 02 00 01"));

        // Assert
        harness.NextPacket().ShouldBe(Hex.Parse("62 02 00 02"));
        harness.NextPacket().ShouldBe(ClientPackets.PubRel1);
    }

    /// <summary>
    /// Proves a PUBACK for the identifier of a QoS 2 publish is an acknowledgement of the wrong kind: the client
    /// sends DISCONNECT 0x82 and the publish completes with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubAckForQoS2Publish_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PubAck1);
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();
        MqttRequestResult result = await publish;

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ProtocolError, null, null)]);
    }

    /// <summary>
    /// Proves a PUBCOMP for a QoS 2 publish that has had no PUBREC is an acknowledgement of the wrong kind: the
    /// client sends DISCONNECT 0x82 and the publish completes with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubCompBeforePubRec_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PubComp1);
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();
        MqttRequestResult result = await publish;

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ProtocolError, null, null)]);
    }

    /// <summary>
    /// Proves publishes stop at the queued-byte limit while the link holds every write: QoS 0 publishes of 4 KiB,
    /// 4,105 bytes each on the wire, are taken until the next would pass 1 MiB, which fails at once with
    /// <see cref="MqttRequestStatus.SendQueueFull"/> and rents nothing; once the writes end every buffer is back and
    /// publishing works again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_WritesHeld_StopsAtTheQueuedByteLimit()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        harness.Link.HoldWrites();
        byte[] payload = new byte[4096];
        int taken = 0;
        MqttRequestResult refused = default;

        // Act
        for (int i = 0; i < 1_000; i++)
        {
            MqttRequestResult result = await harness.Client.PublishAsync("a/b", payload, MqttQoS.AtMostOnce);
            if (result.Status != MqttRequestStatus.Completed)
            {
                refused = result;
                break;
            }

            taken++;
        }

        int outstandingWhenFull = pool.Outstanding;
        harness.Link.CompleteHeldWrites();
        await harness.Link.WhenWrittenAsync(1 + taken);
        await pool.WhenNoneOutstandingAsync();
        MqttRequestResult afterwards = await harness.Client.PublishAsync("a/b", payload, MqttQoS.AtMostOnce);

        // Assert
        taken.ShouldBe(255);
        ((long)taken * 4_105).ShouldBeLessThanOrEqualTo(ClientLimits.MaxPendingPublishBytes);
        refused.Status.ShouldBe(MqttRequestStatus.SendQueueFull);
        outstandingWhenFull.ShouldBe(taken);
        afterwards.Status.ShouldBe(MqttRequestStatus.Completed);
        pool.FaultyReturns.ShouldBe(0);
    }

    /// <summary>
    /// Proves one publish larger than the queued-byte limit is taken when nothing is queued, so a large message
    /// can still be sent, and that the next publish behind it fails with
    /// <see cref="MqttRequestStatus.SendQueueFull"/> until it is written.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_LargerThanTheLimitWithNothingQueued_IsTaken()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Link.HoldWrites();
        byte[] large = new byte[(int)ClientLimits.MaxPendingPublishBytes + 1];

        // Act
        MqttRequestResult first = await harness.Client.PublishAsync("a/b", large, MqttQoS.AtMostOnce);
        MqttRequestResult second = await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
        harness.Link.CompleteHeldWrites();

        // Assert
        first.Status.ShouldBe(MqttRequestStatus.Completed);
        second.Status.ShouldBe(MqttRequestStatus.SendQueueFull);
    }

    /// <summary>
    /// Proves a QoS 0 <c>TryPublish</c> writes its packet, reports that it was taken, and holds no packet
    /// identifier.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS0_WritesThePacketAndReturnsTrue()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        bool taken = harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtMostOnce, out MqttRequestStatus failure);

        // Assert
        taken.ShouldBeTrue();
        failure.ShouldBe(MqttRequestStatus.Completed);
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
        harness.Client.RequestsInFlight.ShouldBe(0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a QoS 1 <c>TryPublish</c> writes its packet and reports that it was taken at once, and that its packet
    /// identifier stays in use until the PUBACK, which ends the exchange without anything to read.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS1_HoldsItsIdentifierUntilThePubAck()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        bool taken = harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus failure);
        byte[] written = harness.NextPacket();
        int inFlightBeforePubAck = harness.Client.RequestsInFlight;
        harness.Link.Deliver(ClientPackets.PubAck1);

        // Assert
        taken.ShouldBeTrue();
        failure.ShouldBe(MqttRequestStatus.Completed);
        written.ShouldBe(ClientPackets.PublishQoS1);
        inFlightBeforePubAck.ShouldBe(1);
        harness.Client.RequestsInFlight.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a PUBACK that refuses a <c>TryPublish</c> ends its exchange like any other: the identifier is freed,
    /// nobody is told, and the connection goes on.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS1Refused_FreesTheIdentifierAndGoesOn()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("40 03 00 01 97"));

        // Assert
        harness.Client.RequestsInFlight.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Closed.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a QoS 2 <c>TryPublish</c> answers the PUBREC with PUBREL, keeps its identifier, and ends on the
    /// PUBCOMP.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS2_SendsPubRelOnPubRecAndEndsOnPubComp()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        bool taken = harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out _);
        byte[] written = harness.NextPacket();
        harness.Link.Deliver(ClientPackets.PubRec1);
        byte[] pubRel = harness.NextPacket();
        int inFlightBeforePubComp = harness.Client.RequestsInFlight;
        harness.Link.Deliver(ClientPackets.PubComp1);

        // Assert
        taken.ShouldBeTrue();
        written.ShouldBe(ClientPackets.PublishQoS2);
        pubRel.ShouldBe(ClientPackets.PubRel1);
        inFlightBeforePubComp.ShouldBe(1);
        harness.Client.RequestsInFlight.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a QoS 2 <c>TryPublish</c> refused at PUBREC ends there: the identifier is freed and no PUBREL is sent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS2RefusedAtPubRec_EndsWithoutPubRel()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out _);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("50 03 00 01 97"));

        // Assert
        harness.Client.RequestsInFlight.ShouldBe(0);
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves <c>TryPublish</c> counts against the server's Receive Maximum like <c>PublishAsync</c>: with a
    /// maximum of 2 reached, a third returns <see langword="false"/> with
    /// <see cref="MqttRequestStatus.ReceiveMaximumReached"/> and sends nothing, and a PUBACK makes room for the next.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_ReceiveMaximumOfTwoReached_ReturnsFalseUntilAPubAckFreesASlot()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckReceiveMaximum2);
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);
        harness.NextPacket();
        harness.NextPacket();

        // Act
        bool third = harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus thirdFailure);
        byte[] writtenAfterTheThird = harness.Link.TakeWritten();
        harness.Link.Deliver(ClientPackets.PubAck1);
        bool fourth = harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus fourthFailure);

        // Assert
        third.ShouldBeFalse();
        thirdFailure.ShouldBe(MqttRequestStatus.ReceiveMaximumReached);
        writtenAfterTheThird.ShouldBeEmpty();
        fourth.ShouldBeTrue();
        fourthFailure.ShouldBe(MqttRequestStatus.Completed);
        harness.NextPacket().ShouldBe(Hex.Parse("32 0A 00 03 61 2F 62 00 03 00 68 69"));
    }

    /// <summary>
    /// Proves a <c>TryPublish</c> above the server's Maximum QoS returns <see langword="false"/> with
    /// <see cref="MqttRequestStatus.QoSNotSupported"/> and sends nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_AboveMaximumQoS_ReturnsFalseWithQoSNotSupported()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumQoS1);

        // Act
        bool taken = harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out MqttRequestStatus failure);

        // Assert
        taken.ShouldBeFalse();
        failure.ShouldBe(MqttRequestStatus.QoSNotSupported);
        harness.Link.TakeWritten().ShouldBeEmpty();
        harness.Client.RequestsInFlight.ShouldBe(0);
    }

    /// <summary>
    /// Proves a <c>TryPublish</c> one byte over the server's Maximum Packet Size returns <see langword="false"/>
    /// with <see cref="MqttRequestStatus.PacketTooLarge"/> and sends nothing, while one of exactly that size goes out.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_OverMaximumPacketSize_ReturnsFalseWithPacketTooLarge()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumPacketSize32);

        // Act
        bool tooLarge = harness.Client.TryPublish("a/b", new byte[23], MqttQoS.AtLeastOnce, out MqttRequestStatus failure);
        byte[] writtenAfterTooLarge = harness.Link.TakeWritten();
        bool fits = harness.Client.TryPublish("a/b", new byte[22], MqttQoS.AtLeastOnce, out _);

        // Assert
        tooLarge.ShouldBeFalse();
        failure.ShouldBe(MqttRequestStatus.PacketTooLarge);
        writtenAfterTooLarge.ShouldBeEmpty();
        fits.ShouldBeTrue();
        harness.NextPacket().Length.ShouldBe(32);
    }

    /// <summary>
    /// Proves a <c>TryPublish</c> before the client is connected, or after its connection has ended, returns
    /// <see langword="false"/> with <see cref="MqttRequestStatus.NotConnected"/> and rents nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_NotConnected_ReturnsFalseWithNotConnected()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness neverConnected = ClientHarness.Create(pool: pool);
        ClientHarness ended = await ConnectAsync();
        ended.Link.EndFromPeer();

        // Act
        bool beforeConnect = neverConnected.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus beforeFailure);
        bool afterEnd = ended.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus afterFailure);

        // Assert
        beforeConnect.ShouldBeFalse();
        beforeFailure.ShouldBe(MqttRequestStatus.NotConnected);
        neverConnected.Connector.Links.ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
        afterEnd.ShouldBeFalse();
        afterFailure.ShouldBe(MqttRequestStatus.NotConnected);
        ended.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves <c>TryPublish</c> stops at the queued-byte limit while the link holds every write: the publish that
    /// would pass 1 MiB returns <see langword="false"/> with <see cref="MqttRequestStatus.SendQueueFull"/>, and once
    /// the writes end every buffer is back and publishing works again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_WritesHeld_StopsAtTheQueuedByteLimit()
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        harness.Link.HoldWrites();
        byte[] payload = new byte[4096];
        int taken = 0;
        MqttRequestStatus refusal = MqttRequestStatus.Completed;

        // Act
        while (taken < 1_000 && harness.Client.TryPublish("a/b", payload, MqttQoS.AtMostOnce, out refusal))
        {
            taken++;
        }

        harness.Link.CompleteHeldWrites();
        await harness.Link.WhenWrittenAsync(1 + taken);
        await pool.WhenNoneOutstandingAsync();
        bool afterwards = harness.Client.TryPublish("a/b", payload, MqttQoS.AtMostOnce, out _);

        // Assert
        taken.ShouldBe(255);
        refusal.ShouldBe(MqttRequestStatus.SendQueueFull);
        afterwards.ShouldBeTrue();
        pool.FaultyReturns.ShouldBe(0);
    }

    /// <summary>
    /// Proves a topic MQTT cannot carry as a topic name makes <c>TryPublish</c> throw
    /// <see cref="ArgumentException"/> before anything is written or any packet identifier is used: the next valid
    /// QoS 1 publish still gets identifier 1.
    /// </summary>
    /// <param name="index">
    /// The index of the topic in <see cref="s_topicsThatCannotBeSent"/>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task TryPublish_TopicCannotBeSent_ThrowsAndWritesNothing(int index)
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        string topic = s_topicsThatCannotBeSent[index];

        // Act
        Exception? exception = Record.Exception(() => { harness.Client.TryPublish(topic, s_hi, MqttQoS.AtLeastOnce, out _); });
        byte[] writtenAfterTheThrow = harness.Link.TakeWritten();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);

        // Assert
        ArgumentException argumentException = exception.ShouldBeOfType<ArgumentException>();
        argumentException.ParamName.ShouldBe("topic");
        writtenAfterTheThrow.ShouldBeEmpty();
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS1);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a null topic makes <c>TryPublish</c> throw <see cref="ArgumentNullException"/>, and a QoS above 2
    /// <see cref="ArgumentOutOfRangeException"/>, and that neither sends anything.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_NullTopicOrQoSAbove2_Throws()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        Exception? nullTopic = Record.Exception(() => { harness.Client.TryPublish(null!, s_hi, MqttQoS.AtMostOnce, out _); }); // The null is the point of the test.
        Exception? qosAbove2 = Record.Exception(() => { harness.Client.TryPublish("a/b", s_hi, (MqttQoS)3, out _); });

        // Assert
        nullTopic.ShouldBeOfType<ArgumentNullException>().ParamName.ShouldBe("topic");
        qosAbove2.ShouldBeOfType<ArgumentOutOfRangeException>().ParamName.ShouldBe("qos");
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves <c>TryPublish</c> copies its payload before it returns and keeps the order of the calls, also between
    /// calls of <c>PublishAsync</c>: three publishes made while a write is held go out afterwards in call order, with
    /// the bytes they had when they were made.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_BetweenPublishAsyncCallsWhileAWriteIsHeld_WritesInCallOrder()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        byte[] payload = "2"u8.ToArray();
        harness.Link.HoldWrites();
        _ = harness.Client.PublishAsync("a/b", "1"u8.ToArray(), MqttQoS.AtMostOnce);
        harness.Client.TryPublish("a/b", payload, MqttQoS.AtMostOnce, out _);
        _ = harness.Client.PublishAsync("a/b", "3"u8.ToArray(), MqttQoS.AtMostOnce);
        int writesWhileHeld = harness.Link.WriteCount;

        // Act
        payload[0] = (byte)'X';
        harness.Link.CompleteHeldWrites();
        await harness.Link.WhenWrittenAsync(writesWhileHeld + 3);

        // Assert
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 31"));
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 32"));
        harness.NextPacket().ShouldBe(Hex.Parse("30 07 00 03 61 2F 62 00 33"));
    }

    /// <summary>
    /// Proves a <c>TryPublish</c> and a <c>PublishAsync</c> in flight together each end on their own PUBACK: the
    /// PUBACK of the first completes nothing, and the PUBACK of the second completes the awaited result.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_ThenPublishAsync_CompletesOnlyThePublishAsync()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);
        ValueTask<MqttRequestResult> awaited = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Act
        harness.Link.Deliver(ClientPackets.PubAck1);
        bool completedByTheFirstPubAck = awaited.IsCompleted;
        harness.Link.Deliver(Hex.Parse("40 03 00 02 10"));
        MqttRequestResult result = await awaited;

        // Assert
        completedByTheFirstPubAck.ShouldBeFalse();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.NoMatchingSubscribers));
        harness.Client.RequestsInFlight.ShouldBe(0);
    }

    /// <summary>
    /// Proves publishes made with <c>TryPublish</c> and still in flight when the connection ends are dropped with
    /// it, also one already released with PUBREL: nothing is left in flight, the end is reported once, and every
    /// buffer comes back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_ConnectionLostInFlight_EndsTheRecordsWithTheConnection()
    {
        // Arrange
        CountingPool pool = new();
        TaskCompletionSource closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        ClientHarness harness = ClientHarness.Create(pool: pool, onClosed: _ => closed.TrySetResult());
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out _);
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out _);
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out _);
        harness.Link.Deliver(Hex.Parse("50 02 00 03"));
        int inFlightBeforeTheEnd = harness.Client.RequestsInFlight;

        // Act
        harness.Link.EndFromPeer();
        await closed.Task.Within("the end of the connection");

        // Assert
        inFlightBeforeTheEnd.ShouldBe(3);
        harness.Client.RequestsInFlight.ShouldBe(0);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ConnectionLost, MqttReasonCode.Success, null, null)]);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a PUBACK for the identifier of a QoS 2 <c>TryPublish</c> is still an acknowledgement of the wrong kind:
    /// the client sends DISCONNECT 0x82.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_PubAckForQoS2TryPublish_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.ExactlyOnce, out _);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(ClientPackets.PubAck1);
        byte[] disconnect = harness.NextPacket();

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        harness.Client.IsConnected.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that <c>PublishAsync</c> and <c>TryPublish</c> with a lifetime and properties write the properties in
    /// the order of the standard behind the Message Expiry Interval, and without it when there is no lifetime.
    /// </summary>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublishAsync_WithLifetimeAndProperties_WritesThemBehindTheLifetime(bool tryPublish)
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        PublishWithEveryProperty(harness.Client, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(60), tryPublish);
        byte[] withLifetime = harness.NextPacket();
        PublishWithEveryProperty(harness.Client, MqttQoS.AtLeastOnce, expiresIn: null, tryPublish);
        byte[] withoutLifetime = harness.NextPacket();

        // Assert
        // Message Expiry Interval 60, Payload Format Indicator 1, Content Type "text", Response Topic "r/1",
        // Correlation Data 01 02, user property k=v.
        withLifetime.ShouldBe(Hex.Parse(
            "30 28 00 03 61 2F 62 20 02 00 00 00 3C 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
            + "26 00 01 6B 00 01 76 68 69"));
        withoutLifetime.ShouldBe(Hex.Parse(
            "32 25 00 03 61 2F 62 00 01 1B 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
            + "26 00 01 6B 00 01 76 68 69"));
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a lifetime is written as whole seconds rounded down, at least 1 and at most
    /// <see cref="uint.MaxValue"/>, by <c>PublishAsync</c> and by <c>TryPublish</c>.
    /// </summary>
    /// <param name="ticks">
    /// The lifetime in ticks.
    /// </param>
    /// <param name="expected">
    /// The Message Expiry Interval written, four bytes in hex.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(1L, "00 00 00 01")]
    [InlineData(9_990_000L, "00 00 00 01")]
    [InlineData(19_990_000L, "00 00 00 01")]
    [InlineData(905_000_000L, "00 00 00 5A")]
    [InlineData(42_949_672_950_000_000L, "FF FF FF FF")]
    [InlineData(42_949_672_960_000_000L, "FF FF FF FF")]
    [InlineData(long.MaxValue, "FF FF FF FF")]
    public async Task PublishAsync_Lifetime_IsWrittenAsWholeSecondsRoundedDown(long ticks, string expected)
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        TimeSpan lifetime = TimeSpan.FromTicks(ticks);
        byte[] packet = Hex.Parse("30 0D 00 03 61 2F 62 05 02 " + expected + " 68 69");

        // Act
        await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce, lifetime, default);
        byte[] published = harness.NextPacket();
        harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtMostOnce, lifetime, default, out _);
        byte[] tried = harness.NextPacket();

        // Assert
        published.ShouldBe(packet);
        tried.ShouldBe(packet);
    }

    /// <summary>
    /// Proves that a lifetime of zero or less throws <see cref="ArgumentOutOfRangeException"/> naming it, before
    /// anything is written or any packet identifier is used: the next QoS 1 publish still gets identifier 1.
    /// </summary>
    /// <param name="ticks">
    /// The lifetime in ticks.
    /// </param>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0L, false)]
    [InlineData(-1L, false)]
    [InlineData(long.MinValue, false)]
    [InlineData(0L, true)]
    [InlineData(-1L, true)]
    public async Task PublishAsync_LifetimeZeroOrLess_ThrowsAndUsesNoIdentifier(long ticks, bool tryPublish)
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        TimeSpan lifetime = TimeSpan.FromTicks(ticks);

        // Act
        Exception? exception = Record.Exception(() =>
        {
            if (tryPublish)
            {
                harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, lifetime, default, out _);
            }
            else
            {
                _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce, lifetime, default);
            }
        });
        byte[] writtenAfterTheThrow = harness.Link.TakeWritten();
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        exception.ShouldBeOfType<ArgumentOutOfRangeException>().ParamName.ShouldBe("expiresIn");
        writtenAfterTheThrow.ShouldBeEmpty();
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS1);
    }

    /// <summary>
    /// Proves that properties MQTT cannot carry throw an <see cref="ArgumentException"/> naming them, before anything
    /// is written, rented or any packet identifier is used: the next QoS 1 publish still gets identifier 1.
    /// </summary>
    /// <param name="fault">
    /// The fault, numbered for <see cref="PublishWithFault"/>.
    /// </param>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(3, false)]
    [InlineData(4, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(3, true)]
    [InlineData(4, true)]
    public async Task PublishAsync_PropertiesCannotBeSent_ThrowsAndWritesNothing(int fault, bool tryPublish)
    {
        // Arrange
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);

        // Act
        Exception? exception = Record.Exception(() => PublishWithFault(harness.Client, fault, tryPublish));
        byte[] writtenAfterTheThrow = harness.Link.TakeWritten();
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        exception.ShouldBeAssignableTo<ArgumentException>()!.ParamName.ShouldBe("properties");
        writtenAfterTheThrow.ShouldBeEmpty();
        harness.NextPacket().ShouldBe(ClientPackets.PublishQoS1);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the properties count in the server's Maximum Packet Size: with a user property, a publish one
    /// byte over it fails with <see cref="MqttRequestStatus.PacketTooLarge"/> and sends nothing, while one of
    /// exactly that size goes out, through <c>PublishAsync</c> and <c>TryPublish</c> alike.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_PropertiesOverMaximumPacketSize_FailsWithPacketTooLarge()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumPacketSize32);
        MqttWireUserProperty[] userProperty = [new("k", "v")];

        // Act
        MqttRequestResult tooLarge = await harness.Client.PublishAsync("a/b", new byte[18], MqttQoS.AtMostOnce, null,
            new MqttPublishProperties { UserProperties = userProperty });
        bool triedTooLarge = harness.Client.TryPublish("a/b", new byte[18], MqttQoS.AtMostOnce, null,
            new MqttPublishProperties { UserProperties = userProperty }, out MqttRequestStatus failure);
        byte[] writtenAfterTooLarge = harness.Link.TakeWritten();
        MqttRequestResult fits = await harness.Client.PublishAsync("a/b", new byte[17], MqttQoS.AtMostOnce, null,
            new MqttPublishProperties { UserProperties = userProperty });
        byte[] fitting = harness.NextPacket();

        // Assert
        tooLarge.Status.ShouldBe(MqttRequestStatus.PacketTooLarge);
        triedTooLarge.ShouldBeFalse();
        failure.ShouldBe(MqttRequestStatus.PacketTooLarge);
        writtenAfterTooLarge.ShouldBeEmpty();
        fits.Status.ShouldBe(MqttRequestStatus.Completed);
        fitting.Length.ShouldBe(32);
    }

    /// <summary>
    /// Proves that a publish with no lifetime and default properties writes exactly the bytes of the overload
    /// without them, at QoS 0, 1 and 2, through <c>PublishAsync</c> and <c>TryPublish</c>.
    /// </summary>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce)]
    [InlineData(MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce)]
    public async Task PublishAsync_NoLifetimeAndDefaultProperties_WritesTheBytesOfTheShorterOverload(MqttQoS qos)
    {
        // Arrange
        ClientHarness before = await ConnectAsync();
        ClientHarness after = await ConnectAsync();
        ClientHarness triedBefore = await ConnectAsync();
        ClientHarness triedAfter = await ConnectAsync();

        // Act
        _ = before.Client.PublishAsync("a/b", s_hi, qos);
        _ = after.Client.PublishAsync("a/b", s_hi, qos, null, default);
        triedBefore.Client.TryPublish("a/b", s_hi, qos, out _);
        triedAfter.Client.TryPublish("a/b", s_hi, qos, null, default, out _);

        // Assert
        byte[] expected = before.NextPacket();
        after.NextPacket().ShouldBe(expected);
        triedBefore.NextPacket().ShouldBe(expected);
        triedAfter.NextPacket().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that properties are encoded straight into the packet's buffer, with no buffer of their own: the one
    /// rent is the packet's, which goes back to the pool once written.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_PropertiesOver256Bytes_WritesThemAndReturnsEveryBuffer()
    {
        // Arrange
        CountingPool pool = new();
        List<int> rents = [];
        pool.Renting = rents.Add;
        ClientHarness harness = await ConnectAsync(pool: pool);
        string contentType = new('c', 300);
        rents.Clear();

        // Act
        await harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce, null,
            new MqttPublishProperties { ContentType = contentType });
        byte[] written = harness.NextPacket();

        // Assert
        // A remaining length of 312 and a property length of 303, each a two-byte Variable Byte Integer.
        written.Length.ShouldBe(315);
        written.AsSpan(0, 10).ToArray().ShouldBe(Hex.Parse("30 B8 02 00 03 61 2F 62 AF 02"));
        written.AsSpan(10, 3).ToArray().ShouldBe(Hex.Parse("03 01 2C"));
        written.AsSpan(13, 300).ToArray().ShouldAllBe(b => b == (byte)'c');
        written.AsSpan(313).ToArray().ShouldBe(s_hi);
        rents.ShouldBe([315]);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the largest Correlation Data, 65,535 bytes, is encoded into the packet at the offset its measured
    /// size gives, with three-byte lengths in front of the packet and of the properties, and no buffer of its own:
    /// the packet's is the one rent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_LargestCorrelationData_IsWrittenIntoThePacketWithNoBufferOfItsOwn()
    {
        // Arrange
        CountingPool pool = new();
        List<int> rents = [];
        pool.Renting = rents.Add;
        ClientHarness harness = await ConnectAsync(pool: pool);
        byte[] correlationData = new byte[65_535];
        correlationData.AsSpan().Fill(0x5A);
        rents.Clear();

        // Act
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce, null,
            new MqttPublishProperties { CorrelationData = correlationData });
        byte[] written = harness.NextPacket();

        // Assert: a remaining length of 65,550 and a property length of 65,538.
        written.ShouldBe(
        [
            .. Hex.Parse("32 8E 80 04 00 03 61 2F 62 00 01 82 80 04 09 FF FF"), .. correlationData, .. s_hi,
        ]);
        rents.ShouldBe([written.Length]);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a publish whose user properties a caller changes on another thread between their measuring and
    /// their writing fails as a caller's bug and changes nothing: whether the new value is longer, which overruns the
    /// room measured for it, or shorter, which leaves it part empty, the call throws, nothing is written, and the
    /// record and its packet identifier, the bytes reserved among those waiting and the packet's buffer are given
    /// back, and the next publish goes out.
    /// </summary>
    /// <param name="longer">
    /// Whether the new value is longer than the one measured, rather than shorter.
    /// </param>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task PublishAsync_UserPropertyChangedWhileSending_ThrowsAndGivesEverythingBack(bool longer,
        bool tryPublish)
    {
        // Arrange: the value changes at the moment the packet's buffer is rented, after it was measured.
        CountingPool pool = new();
        ClientHarness harness = await ConnectAsync(pool: pool);
        MqttWireUserProperty[] userProperties = [new("k", "value")];
        pool.Renting = _ =>
        {
            pool.Renting = null;
            userProperties[0] = new MqttWireUserProperty("k", longer ? "a much longer value" : "v");
        };

        // Act
        Exception? exception = Record.Exception(() =>
        {
            MqttPublishProperties properties = new() { UserProperties = userProperties };
            if (tryPublish)
            {
                harness.Client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, null, properties, out _);
            }
            else
            {
                _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce, null, properties);
            }
        });
        byte[] writtenAfterTheThrow = harness.Link.TakeWritten();
        int inFlight = harness.Client.RequestsInFlight;
        long pending = harness.Client.PendingPublishBytes;
        int outstanding = pool.Outstanding;
        _ = harness.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);

        // Assert
        exception.ShouldBeAssignableTo<ArgumentException>().ShouldNotBeNull();
        writtenAfterTheThrow.ShouldBeEmpty();
        inFlight.ShouldBe(0);
        pending.ShouldBe(0);
        outstanding.ShouldBe(0);
        harness.NextPacket().ShouldBe(Hex.Parse("32 0A 00 03 61 2F 62 00 02 00 68 69"));
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Publishes "hi" to "a/b" with every property a client sends: Payload Format Indicator 1, Content Type "text",
    /// Response Topic "r/1", Correlation Data 01 02 and the user property k=v.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="expiresIn">
    /// The lifetime, or <see langword="null"/> for none.
    /// </param>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    private static void PublishWithEveryProperty(MqttWireClient client, MqttQoS qos, TimeSpan? expiresIn, bool tryPublish)
    {
        MqttPublishProperties properties = new()
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            ContentType = "text",
            ResponseTopic = "r/1",
            CorrelationData = [1, 2],
            UserProperties = new MqttWireUserProperty[] { new("k", "v") },
        };
        if (tryPublish)
        {
            client.TryPublish("a/b", s_hi, qos, expiresIn, properties, out _).ShouldBeTrue();
        }
        else
        {
            _ = client.PublishAsync("a/b", s_hi, qos, expiresIn, properties);
        }
    }

    /// <summary>
    /// Publishes at QoS 1 with properties MQTT cannot carry, which throws.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="fault">
    /// 0, a Payload Format Indicator of 2; 1, a Content Type with U+0000; 2, a Response Topic with a wildcard; 3,
    /// Correlation Data over 65,535 bytes; 4, a user property value with an unpaired surrogate.
    /// </param>
    /// <param name="tryPublish">
    /// Whether to publish with <c>TryPublish</c> rather than <c>PublishAsync</c>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="fault"/> is not one of the faults.
    /// </exception>
    private static void PublishWithFault(MqttWireClient client, int fault, bool tryPublish)
    {
        MqttPublishProperties properties = fault switch
        {
            0 => new MqttPublishProperties { PayloadFormat = (MqttPayloadFormat)2 },
            1 => new MqttPublishProperties { ContentType = "a\0b" },
            2 => new MqttPublishProperties { ResponseTopic = "a/+" },
            3 => new MqttPublishProperties { CorrelationData = new byte[65_536] },
            4 => new MqttPublishProperties { UserProperties = new MqttWireUserProperty[] { new("k", "\uDC00") } },
            _ => throw new ArgumentOutOfRangeException(nameof(fault), fault, "No such fault."),
        };
        if (tryPublish)
        {
            client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, null, properties, out _);
        }
        else
        {
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce, null, properties);
        }
    }

    /// <summary>
    /// Creates a client and connects it with the given CONNACK, taking the CONNECT it wrote.
    /// </summary>
    /// <param name="connAck">
    /// The server's CONNACK, or <see langword="null"/> for a plain accepting one.
    /// </param>
    /// <param name="pool">
    /// The pool the client rents from, or <see langword="null"/> for the shared pool.
    /// </param>
    /// <returns>
    /// The harness around the connected client.
    /// </returns>
    private static async Task<ClientHarness> ConnectAsync(byte[]? connAck = null, CountingPool? pool = null)
    {
        ClientHarness harness = ClientHarness.Create(pool: pool);
        await harness.ConnectAsync(connAck ?? ClientPackets.ConnAckAccepted);
        harness.NextPacket();
        return harness;
    }
}
