using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests subscribing and unsubscribing from the client: what is written, how the acknowledgement completes the
/// request, cancellation of the wait, and the acknowledgements the read loop refuses.
/// </summary>
public sealed class SubscribeTests
{
    /// <summary>
    /// Proves a subscribe writes the SUBSCRIBE and completes on the SUBACK with the QoS the server granted.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_Granted_WritesSubscribeAndReturnsGrantedQoS()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        byte[] written = harness.NextPacket();
        bool completedBeforeSubAck = subscribe.IsCompleted;

        // Act
        harness.Link.Deliver(KnownPackets.SubAck);
        MqttRequestResult result = await subscribe;

        // Assert
        written.ShouldBe(KnownPackets.Subscribe);
        completedBeforeSubAck.ShouldBeFalse();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.GrantedQoS1));
        result.GrantedQoS.ShouldBe(MqttQoS.AtLeastOnce);
    }

    /// <summary>
    /// Proves a subscribe reports the QoS the server granted when it is lower than the one asked for.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_GrantedLess_ReturnsWhatWasGranted()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("90 04 00 01 00 00"));
        MqttRequestResult result = await subscribe;

        // Assert
        result.GrantedQoS.ShouldBe(MqttQoS.AtMostOnce);
    }

    /// <summary>
    /// Proves a subscription the server refuses completes with the server's code, is not a success and grants no
    /// QoS.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_Refused_ReturnsTheCode()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("90 04 00 01 00 87"));
        MqttRequestResult result = await subscribe;

        // Assert
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.NotAuthorized));
        result.IsSuccess.ShouldBeFalse();
        result.GrantedQoS.ShouldBeNull();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a filter that is not valid is refused with an <see cref="ArgumentException"/> before anything is
    /// written, and uses no packet identifier.
    /// </summary>
    /// <param name="filter">
    /// The invalid filter.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("")]
    [InlineData("a/#/b")]
    [InlineData("a+")]
    [InlineData("a\0")]
    public async Task SubscribeAsync_InvalidFilter_ThrowsAndWritesNothing(string filter)
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        Action subscribe = () => harness.Client.SubscribeAsync(filter, MqttQoS.AtLeastOnce);
        Action unsubscribe = () => harness.Client.UnsubscribeAsync(filter);

        // Assert
        subscribe.ShouldThrow<ArgumentException>();
        unsubscribe.ShouldThrow<ArgumentException>();
        harness.Link.TakeWritten().ShouldBeEmpty();
        ValueTask<MqttRequestResult> next = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket().ShouldBe(KnownPackets.Subscribe);
        harness.Link.Deliver(KnownPackets.SubAck);
        (await next).IsSuccess.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS above 2 is refused with an <see cref="ArgumentOutOfRangeException"/> before anything is written.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_QoSAboveTwo_ThrowsAndWritesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();

        // Act
        Action subscribe = () => harness.Client.SubscribeAsync("a/+", (MqttQoS)3);

        // Assert
        subscribe.ShouldThrow<ArgumentOutOfRangeException>();
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a subscribe on a client that is not connected fails at once with
    /// <see cref="MqttRequestStatus.NotConnected"/> and writes nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_NotConnected_FailsAtOnce()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create();

        // Act
        MqttRequestResult subscribe = await harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        MqttRequestResult identified = await harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, 7);
        MqttRequestResult unsubscribe = await harness.Client.UnsubscribeAsync("a/+");

        // Assert
        subscribe.Status.ShouldBe(MqttRequestStatus.NotConnected);
        identified.Status.ShouldBe(MqttRequestStatus.NotConnected);
        unsubscribe.Status.ShouldBe(MqttRequestStatus.NotConnected);
    }

    /// <summary>
    /// Proves that a subscribe with a Subscription Identifier writes it as the one property of the SUBSCRIBE, to a
    /// server that announced it supports them and to one that announced nothing, and completes on the SUBACK like
    /// any other.
    /// </summary>
    /// <param name="connAck">
    /// The server's CONNACK.
    /// </param>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    /// <param name="expected">
    /// The SUBSCRIBE for "a/+" at QoS 1 with the packet identifier 1.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("20 03 00 00 00", 7u, "82 0B 00 01 02 0B 07 00 03 61 2F 2B 01")]
    [InlineData("20 05 00 00 02 29 01", 7u, "82 0B 00 01 02 0B 07 00 03 61 2F 2B 01")]
    [InlineData("20 03 00 00 00", 128u, "82 0C 00 01 03 0B 80 01 00 03 61 2F 2B 01")]
    [InlineData("20 05 00 00 02 29 01", 268_435_455u, "82 0E 00 01 05 0B FF FF FF 7F 00 03 61 2F 2B 01")]
    public async Task SubscribeAsync_WithSubscriptionIdentifier_WritesItAndReturnsGrantedQoS(string connAck,
        uint identifier, string expected)
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(Hex.Parse(connAck));
        ValueTask<MqttRequestResult> subscribe =
            harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, identifier);
        byte[] written = harness.NextPacket();

        // Act
        harness.Link.Deliver(KnownPackets.SubAck);
        MqttRequestResult result = await subscribe;

        // Assert
        written.ShouldBe(Hex.Parse(expected));
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.GrantedQoS1));
    }

    /// <summary>
    /// Proves that a subscribe with a Subscription Identifier to a server that announced it supports none fails at
    /// once with <see cref="MqttRequestStatus.SubscriptionIdentifiersNotSupported"/>, writes nothing and uses no
    /// packet identifier: the subscribe without one that follows is sent with the first identifier.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_ServerAnnouncedNoSubscriptionIdentifiers_FailsAtOnceAndUsesNoPacketIdentifier()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckNoSubscriptionIdentifiers);

        // Act
        ValueTask<MqttRequestResult> identified = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, 7);
        bool failedAtOnce = identified.IsCompleted;
        MqttRequestResult result = await identified;
        byte[] writtenByIt = harness.Link.TakeWritten();
        ValueTask<MqttRequestResult> plain = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        byte[] writtenAfter = harness.NextPacket();
        harness.Link.Deliver(KnownPackets.SubAck);
        MqttRequestResult granted = await plain;

        // Assert
        failedAtOnce.ShouldBeTrue();
        result.Status.ShouldBe(MqttRequestStatus.SubscriptionIdentifiersNotSupported);
        result.IsSuccess.ShouldBeFalse();
        writtenByIt.ShouldBeEmpty();
        writtenAfter.ShouldBe(KnownPackets.Subscribe);
        granted.GrantedQoS.ShouldBe(MqttQoS.AtLeastOnce);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a Subscription Identifier of 0 or above 268,435,455 is the caller's bug and throws, on a
    /// connected client and on one that is not, before anything is written.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0u)]
    [InlineData(268_435_456u)]
    [InlineData(uint.MaxValue)]
    public async Task SubscribeAsync_SubscriptionIdentifierOutOfRange_ThrowsAndWritesNothing(uint identifier)
    {
        // Arrange
        ClientHarness connected = await ConnectAsync();
        ClientHarness notConnected = ClientHarness.Create();

        // Act
        Action subscribe = () => connected.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, identifier);
        Action subscribeNotConnected =
            () => notConnected.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, identifier);

        // Assert
        subscribe.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("subscriptionIdentifier");
        subscribeNotConnected.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("subscriptionIdentifier");
        connected.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that the size judged against the server's Maximum Packet Size counts the Subscription Identifier: a
    /// SUBSCRIBE of exactly 32 bytes is sent, and the same one with an identifier, two bytes more, fails at once
    /// with <see cref="MqttRequestStatus.PacketTooLarge"/> and writes nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_IdentifierTakesItOverServerMaximumPacketSize_FailsAtOnce()
    {
        // Arrange: a filter of 24 bytes makes a SUBSCRIBE of 32.
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumPacketSize32);
        string filter = new('a', 24);

        // Act
        _ = harness.Client.SubscribeAsync(filter, MqttQoS.AtLeastOnce);
        byte[] plain = harness.NextPacket();
        MqttRequestResult result = await harness.Client.SubscribeAsync(filter, MqttQoS.AtLeastOnce, 1);

        // Assert
        plain.Length.ShouldBe(32);
        result.Status.ShouldBe(MqttRequestStatus.PacketTooLarge);
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a subscribe whose packet is over the server's Maximum Packet Size fails at once with
    /// <see cref="MqttRequestStatus.PacketTooLarge"/> and writes nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_OverServerMaximumPacketSize_FailsAtOnce()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckMaximumPacketSize32);

        // Act
        MqttRequestResult result = await harness.Client.SubscribeAsync(new string('a', 40), MqttQoS.AtLeastOnce);

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.PacketTooLarge);
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a SUBACK with two reason codes, which answers a SUBSCRIBE of one filter, ends the connection with
    /// DISCONNECT 0x82 and completes the subscribe with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_SubAckWithTwoCodes_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("90 05 00 01 00 01 01"));
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();
        MqttRequestResult result = await subscribe;

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ProtocolError, null, null)]);
    }

    /// <summary>
    /// Proves a cancelled wait leaves the identifier in use: the next request gets the next identifier, and the
    /// late SUBACK is accepted without ending the connection.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_Cancelled_KeepsTheIdentifierUntilSubAck()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        using CancellationTokenSource cancellation = new();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, cancellation.Token);
        harness.NextPacket();

        // Act
        await cancellation.CancelAsync();
        Func<Task> wait = async () => await subscribe;
        await wait.ShouldThrowAsync<OperationCanceledException>();
        ValueTask<MqttRequestResult> unsubscribe = harness.Client.UnsubscribeAsync("a/+");
        byte[] written = harness.NextPacket();
        harness.Link.Deliver(KnownPackets.SubAck);
        harness.Link.Deliver(KnownPackets.UnsubAck);
        MqttRequestResult result = await unsubscribe;

        // Assert
        written.ShouldBe(KnownPackets.Unsubscribe);
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
        harness.Client.IsConnected.ShouldBeTrue();
        harness.Link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves a token cancelled before the call throws <see cref="OperationCanceledException"/> with nothing written
    /// and no identifier used.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_AlreadyCancelled_ThrowsAndWritesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        using CancellationTokenSource cancellation = new();
        await cancellation.CancelAsync();

        // Act
        Func<Task> subscribe = async () => await harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, cancellation.Token);
        await subscribe.ShouldThrowAsync<OperationCanceledException>();
        ValueTask<MqttRequestResult> next = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);

        // Assert
        harness.NextPacket().ShouldBe(KnownPackets.Subscribe);
        harness.Link.Deliver(KnownPackets.SubAck);
        (await next).IsSuccess.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the connection tells the reconnecting client whether a SUBSCRIBE went to the send path: not for
    /// a token cancelled before the call, nor for a subscribe that fails at once, which both write nothing and
    /// return a complete task; and for one that was written, also when its wait is cancelled afterwards.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SendSubscribeAsync_SentOrNot_SaysWhetherTheSubscribeWentOut()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(ClientPackets.ConnAckNoSubscriptionIdentifiers);
        using CancellationTokenSource cancelled = new();
        await cancelled.CancelAsync();
        using CancellationTokenSource later = new();

        // Act
        ValueTask<MqttRequestResult> never = harness.Client.SendSubscribeAsync("a/+", MqttQoS.AtLeastOnce, 0,
            out bool sentWhenCancelled, cancelled.Token);
        bool cancelledAtOnce = never.IsCanceled;
        ValueTask<MqttRequestResult> refused = harness.Client.SendSubscribeAsync("a/+", MqttQoS.AtLeastOnce, 7,
            out bool sentWhenRefused, CancellationToken.None);
        bool refusedAtOnce = refused.IsCompleted;
        byte[] writtenByThem = harness.Link.TakeWritten();
        Task<MqttRequestResult> waiting = harness.Client.SendSubscribeAsync("a/+", MqttQoS.AtLeastOnce, 0,
            out bool sentWhenWritten, later.Token).AsTask();
        byte[] written = harness.NextPacket();
        await later.CancelAsync();

        // Assert
        sentWhenCancelled.ShouldBeFalse();
        cancelledAtOnce.ShouldBeTrue();
        sentWhenRefused.ShouldBeFalse();
        refusedAtOnce.ShouldBeTrue();
        (await refused).Status.ShouldBe(MqttRequestStatus.SubscriptionIdentifiersNotSupported);
        writtenByThem.ShouldBeEmpty();
        sentWhenWritten.ShouldBeTrue();
        written.ShouldBe(KnownPackets.Subscribe);
        await waiting.ShouldThrowAsync<OperationCanceledException>();
    }

    /// <summary>
    /// Proves a subscribe still waiting when the connection ends completes with
    /// <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SubscribeAsync_ConnectionEnds_CompletesWithConnectionLost()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.EndFromPeer();
        MqttRequestResult result = await subscribe;

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
    }

    /// <summary>
    /// Proves an unsubscribe writes the UNSUBSCRIBE and completes on the UNSUBACK with success.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task UnsubscribeAsync_Acknowledged_WritesUnsubscribeAndCompletes()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket();
        harness.Link.Deliver(KnownPackets.SubAck);
        await subscribe;
        ValueTask<MqttRequestResult> unsubscribe = harness.Client.UnsubscribeAsync("a/+");
        byte[] written = harness.NextPacket();
        bool completedBeforeUnsubAck = unsubscribe.IsCompleted;

        // Act
        harness.Link.Deliver(KnownPackets.UnsubAck);
        MqttRequestResult result = await unsubscribe;

        // Assert
        written.ShouldBe(KnownPackets.Unsubscribe);
        completedBeforeUnsubAck.ShouldBeFalse();
        result.ShouldBe(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success));
    }

    /// <summary>
    /// Proves an UNSUBACK for the identifier of a subscribe is an acknowledgement of the wrong kind: the client
    /// sends DISCONNECT 0x82.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_UnsubAckForASubscribeIdentifier_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(Hex.Parse("B0 04 00 01 00 00"));
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();
        MqttRequestResult result = await subscribe;

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
    }

    /// <summary>
    /// Proves a SUBACK for the identifier of a publish is an acknowledgement of the wrong kind: the client sends
    /// DISCONNECT 0x82 and the publish completes with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Read_SubAckForAPublishIdentifier_SendsDisconnect82()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync();
        ValueTask<MqttRequestResult> publish = harness.Client.PublishAsync("a/b", "hi"u8.ToArray(), MqttQoS.AtLeastOnce);
        harness.NextPacket();

        // Act
        harness.Link.Deliver(KnownPackets.SubAck);
        byte[] disconnect = harness.NextPacket();
        harness.Link.EndFromPeer();
        MqttRequestResult result = await publish;

        // Assert
        disconnect.ShouldBe(ClientPackets.DisconnectProtocolError);
        result.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        harness.Closed.ShouldBe([new MqttClientCloseInfo(MqttClientCloseReason.ProtocolError, MqttReasonCode.ProtocolError, null, null)]);
    }

    /// <summary>
    /// Creates a client and connects it with the given CONNACK, taking the CONNECT it wrote.
    /// </summary>
    /// <param name="connAck">
    /// The server's CONNACK, or <see langword="null"/> for a plain accepting one.
    /// </param>
    /// <returns>
    /// The harness around the connected client.
    /// </returns>
    private static async Task<ClientHarness> ConnectAsync(byte[]? connAck = null)
    {
        ClientHarness harness = ClientHarness.Create();
        await harness.ConnectAsync(connAck ?? ClientPackets.ConnAckAccepted);
        harness.NextPacket();
        return harness;
    }
}
