using MqttWire.Codec;
using MqttWire.Tests.Link;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests of the reconnecting client's session (the design of sessions, 5.3): with a Session Expiry Interval it
/// connects every attempt with one session, does not subscribe again on Session Present 1, and does on Session
/// Present 0.
/// </summary>
public sealed class ReconnectSessionTests
{
    /// <summary>
    /// The first delay, 500 ms.
    /// </summary>
    private static readonly TimeSpan s_initial = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// The session interval the tests ask for.
    /// </summary>
    private static readonly TimeSpan s_interval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Proves that the constructor refuses a Session Expiry Interval that is negative or not whole seconds.
    /// </summary>
    /// <param name="ticks">
    /// The interval, in ticks.
    /// </param>
    [Theory]
    [InlineData(-10_000_000L)]
    [InlineData(15_000_000L)]
    public void Constructor_InvalidSessionExpiryInterval_Throws(long ticks)
    {
        // Arrange
        TimeSpan interval = TimeSpan.FromTicks(ticks);

        // Act
        Action create = () => ReconnectHarness.Create(sessionExpiryInterval: interval);

        // Assert
        create.ShouldThrow<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// Proves that a reconnect with Session Present 1 makes no subscription again, connects with Clean Start 0, and
    /// reports the session through <c>OnConnected</c>.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1_DoesNotSubscribeAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");

        // Assert
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(1);
        ConnectCodec.TryDecode(packets[0], out ConnectPacket connect).ShouldBe(MqttReasonCode.Success);
        connect.CleanStart.ShouldBeFalse();
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a filter the application unsubscribed while the client was away is unsubscribed on the resumed
    /// connection before <c>OnConnected</c>, since the server kept it with the session.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1_UnsubscribesWhatWasDroppedWhileAway()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        await harness.SubscribeAsync(first, "b/+", MqttQoS.AtLeastOnce, 2);
        first.EndFromPeer();
        await harness.Log.WhenAsync("disconnected");
        MqttRequestResult unsubscribed = await harness.Client.UnsubscribeAsync("a/+");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");

        // Assert
        unsubscribed.Status.ShouldBe(MqttRequestStatus.NotConnected);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a session the server started anew, and whose re-subscribe the connection's end cut short, is
    /// subscribed again when it is resumed: Session Present 1 does not mean it holds the filters that never reached
    /// the server.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAnUnfinishedResubscribe_SubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        await harness.SubscribeAsync(first, "b/+", MqttQoS.AtLeastOnce, 2);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver(ClientPackets.ConnAckAccepted);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await second.WhenWrittenAsync(3);
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);

        // Act
        third.Deliver(ClientPackets.ConnAckSessionPresent);
        await third.WhenWrittenAsync(2);
        third.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await third.WhenWrittenAsync(3);
        third.Deliver(ReconnectHarness.SubAck(2, 0x01));
        await harness.Log.WhenAsync("connected again");

        // Assert
        List<byte[]> packets = ReconnectHarness.Packets(third.TakeWritten());
        packets.Count.ShouldBe(3);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce));
        packets[2].ShouldBe(ReconnectHarness.Subscribe(2, "b/+", MqttQoS.AtLeastOnce));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that an unsubscribe the connection's end cut short, before its UNSUBACK, is made again on the resumed
    /// connection, since the server may still keep the filter with the session.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAnUnansweredUnsubscribe_UnsubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> unsubscribe = harness.Client.UnsubscribeAsync("a/+");
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        MqttRequestResult unsubscribed = await unsubscribe.AsTask().Within("The cut-short unsubscribe");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");

        // Assert
        unsubscribed.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a reconnect with Session Present 0, a session the server no longer had, makes the remembered
    /// subscriptions again.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent0_SubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckAccepted);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");

        // Assert
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that options that set their own <see cref="MqttWireClientOptions.Session"/> are refused when the
    /// reconnecting client has a session: the attempt fails and <c>OnCallbackError</c> reports it.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Attempt_ClientOptionsWithASession_IsRefused()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(
            clientOptions: static (_, _) => ValueTask.FromResult(new MqttWireClientOptions
            {
                Uri = new Uri("ws://test/mqtt"),
                ClientId = "c1",
                Session = new MqttClientSession(TimeSpan.FromMinutes(1)),
            }),
            sessionExpiryInterval: s_interval);

        // Act
        _ = harness.Client.StartAsync();
        await harness.Log.WhenAsync("error");

        // Assert
        harness.Log.Events.ShouldContain("error ArgumentException");
        await harness.StopAsync();
    }
}
