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
    /// Proves that the unsubscribe a resumed connection makes itself, of a filter the application dropped while the
    /// client was away, is made again on the next resumed connection when the first ended before its UNSUBACK.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterItsOwnUnsubscribeWasUnanswered_UnsubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        first.EndFromPeer();
        await harness.Log.WhenAsync("disconnected");
        _ = await harness.Client.UnsubscribeAsync("a/+");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);

        // Act
        third.Deliver(ClientPackets.ConnAckSessionPresent);
        await third.WhenWrittenAsync(2);

        // Assert
        List<byte[]> packets = ReconnectHarness.Packets(third.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that each unsubscribe of a filter is counted on its own: the UNSUBACK of an earlier one does not hide
    /// a later one, made after the filter was subscribed again, that the connection's end left unanswered.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterTheSecondOfTwoUnsubscribesWasUnanswered_UnsubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> earlier = harness.Client.UnsubscribeAsync("a/+");
        await first.WhenWrittenAsync(writes + 1);
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 3);
        ValueTask<MqttRequestResult> later = harness.Client.UnsubscribeAsync("a/+");
        await first.WhenWrittenAsync(writes + 3);
        first.Deliver(ReconnectHarness.UnsubAck(2));
        MqttRequestResult answered = await earlier.AsTask().Within("The answered unsubscribe");
        first.EndFromPeer();
        MqttRequestResult unanswered = await later.AsTask().Within("The unanswered unsubscribe");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");

        // Assert
        answered.Status.ShouldBe(MqttRequestStatus.Completed);
        unanswered.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that an unsubscribe reaches its connection outside the reconnecting client's lock, with a session and
    /// without one: the connection may write the UNSUBSCRIBE on the caller's thread, and that write sees the lock
    /// free.
    /// </summary>
    /// <param name="withSession">
    /// Whether the client has a session.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnsubscribeAsync_Connected_CallsTheConnectionOutsideTheLock(bool withSession)
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: withSession ? s_interval : default);
        MemoryLink link = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(link, "a/+", MqttQoS.AtLeastOnce, 1);
        int writes = 0;
        bool heldDuringTheWrite = false;
        link.Writing = _ =>
        {
            writes++;
            heldDuringTheWrite |= harness.Client.HoldsGate;
        };

        // Act
        ValueTask<MqttRequestResult> unsubscribe = harness.Client.UnsubscribeAsync("a/+");
        link.Deliver(ReconnectHarness.UnsubAck(2));
        MqttRequestResult result = await unsubscribe.AsTask().Within("The unsubscribe");

        // Assert
        result.Status.ShouldBe(MqttRequestStatus.Completed);
        writes.ShouldBe(1);
        heldDuringTheWrite.ShouldBeFalse();
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that an unsubscribe made just as the connection's end is taken in, before the client notes what the
    /// session may keep, is not lost: the connection is forgotten in the same hold of the lock that notes the
    /// filters, so the unsubscribe is counted for it, and the resumed connection unsubscribes.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAnUnsubscribeAsTheConnectionEnds_UnsubscribesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        Task<MqttRequestResult>? unsubscribe = null;
        harness.Client.EndingConnection = () => unsubscribe = harness.Client.UnsubscribeAsync("a/+").AsTask();
        first.EndFromPeer();
        await harness.Log.WhenAsync("disconnected");
        harness.Client.EndingConnection = null;
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);

        // Assert
        Task<MqttRequestResult> made = unsubscribe.ShouldNotBeNull();
        (await made.Within("The unsubscribe")).IsSuccess.ShouldBeFalse();
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a re-subscribe whose SUBACK the connection's end kept back counts among what the server may
    /// keep, since the server may have made the subscription: a filter the application drops before the session is
    /// resumed is unsubscribed on the resumed connection.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAResubscribeLostItsAnswer_UnsubscribesWhatWasDroppedSince()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver(ClientPackets.ConnAckAccepted);
        await second.WhenWrittenAsync(2);
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        MqttRequestResult dropped = await harness.Client.UnsubscribeAsync("a/+");

        // Act
        third.Deliver(ClientPackets.ConnAckSessionPresent);
        await third.WhenWrittenAsync(2);

        // Assert
        dropped.Status.ShouldBe(MqttRequestStatus.NotConnected);
        List<byte[]> packets = ReconnectHarness.Packets(third.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a subscribe of the application's whose SUBACK the connection's end kept back counts among what
    /// the server may keep, since the server may have made the subscription: the caller was told
    /// <c>ConnectionLost</c> and the filter is not remembered, so the resumed connection unsubscribes it.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterASubscribeLostItsAnswer_Unsubscribes()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        MqttRequestResult lost = await subscribe.AsTask().Within("The subscribe");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);

        // Assert
        lost.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a subscribe whose wait for the SUBACK was cancelled counts among what the server may keep too:
    /// the SUBSCRIBE was sent and the filter is not remembered, so the resumed connection unsubscribes it, as a
    /// connection without a session would have lost it.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterASubscribeWasCancelled_Unsubscribes()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        int writes = first.WriteCount;
        using CancellationTokenSource cancel = new();
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, cancel.Token);
        await first.WhenWrittenAsync(writes + 1);
        await cancel.CancelAsync();
        Exception? thrown = await Record.ExceptionAsync(() => subscribe.AsTask().Within("The subscribe"));
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);

        // Assert
        thrown.ShouldBeAssignableTo<OperationCanceledException>();
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Unsubscribe(1, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a subscribe the server answered no longer counts among what the server may keep without being
    /// remembered: after a refusal the resumed connection unsubscribes nothing.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterASubscribeWasRefused_UnsubscribesNothing()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> subscribe = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce);
        await first.WhenWrittenAsync(writes + 1);
        first.Deliver(ReconnectHarness.SubAck(1, 0x87));
        MqttRequestResult refused = await subscribe.AsTask().Within("The subscribe");
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");

        // Assert
        refused.IsSuccess.ShouldBeFalse();
        refused.Status.ShouldBe(MqttRequestStatus.Completed);
        ReconnectHarness.Packets(second.TakeWritten()).Count.ShouldBe(1);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that what the server may keep with a session is every remembered filter and every filter whose
    /// unsubscribe had no answer, each once and in one list sized for them all, so that nothing grows or is copied
    /// twice under the client's lock.
    /// </summary>
    [Fact]
    public void SessionSnapshot_AFilterRememberedAndUnanswered_HoldsItOnce()
    {
        // Arrange
        OrderedDictionary<string, MqttQoS> subscriptions = new(StringComparer.Ordinal)
        {
            ["a/+"] = MqttQoS.AtLeastOnce,
            ["b/+"] = MqttQoS.AtMostOnce,
            ["c/+"] = MqttQoS.ExactlyOnce,
        };
        Dictionary<string, int> unsubscribed = new(StringComparer.Ordinal) { ["c/+"] = 1, ["d/+"] = 2 };

        // Act
        List<string> filters = MqttWireReconnectingClient.SessionSnapshot(subscriptions, unsubscribed);
        List<string> remembered = MqttWireReconnectingClient.SessionSnapshot(subscriptions, unanswered: null);

        // Assert
        filters.ShouldBe(["a/+", "b/+", "c/+", "d/+"]);
        filters.Capacity.ShouldBe(5);
        remembered.ShouldBe(["a/+", "b/+", "c/+"]);
        remembered.Capacity.ShouldBe(3);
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
