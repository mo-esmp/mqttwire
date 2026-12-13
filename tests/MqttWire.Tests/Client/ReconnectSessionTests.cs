using MqttWire.Client;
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
    /// Proves that a subscribe to a filter that is remembered already, whose answer never came, is made certain
    /// when the session is resumed: the server may have replaced the subscription's QoS and Subscription Identifier
    /// or kept the old ones, so the resumed connection subscribes to the filter again as it is remembered, before
    /// <c>OnConnected</c>, and to no other filter; the connection after that subscribes to nothing.
    /// </summary>
    /// <param name="replacement">
    /// What the unanswered subscribe was: "changed", with another identifier, and "cleared", without one, both cut
    /// short by the connection's end; or "cancelled", with another identifier and its wait cancelled.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData("changed")]
    [InlineData("cleared")]
    [InlineData("cancelled")]
    public async Task Reconnect_SessionPresent1AfterAReplacementHadNoAnswer_SubscribesAgainAsRemembered(
        string replacement)
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        await harness.SubscribeAsync(first, "b/+", MqttQoS.AtLeastOnce, 2, subscriptionIdentifier: 8);
        int writes = first.WriteCount;
        using CancellationTokenSource cancel = new();
        ValueTask<MqttRequestResult> replace = replacement == "cleared"
            ? harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, cancel.Token)
            : harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9, cancel.Token);
        await first.WhenWrittenAsync(writes + 1);
        if (replacement == "cancelled")
        {
            await cancel.CancelAsync();
        }
        else
        {
            first.EndFromPeer();
        }

        Exception? thrown = await Record.ExceptionAsync(() => replace.AsTask().Within("The replacement"));
        if (replacement == "cancelled")
        {
            first.EndFromPeer();
        }

        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);
        bool connectedBeforeTheAnswer = harness.Log.Events.Contains("connected again");
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");
        List<byte[]> resumed = ReconnectHarness.Packets(second.TakeWritten());
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        third.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again", 2);

        // Assert
        (thrown is OperationCanceledException).ShouldBe(replacement == "cancelled");
        connectedBeforeTheAnswer.ShouldBeFalse();
        resumed.Count.ShouldBe(2);
        resumed[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        ReconnectHarness.Packets(third.TakeWritten()).Count.ShouldBe(1);
        harness.Log.Events.ShouldNotContain(entry => entry.StartsWith("refused", StringComparison.Ordinal));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a subscribe whose token was cancelled before the call, for which nothing is sent, does not count
    /// among those the server did not answer: the resumed connection sends its CONNECT and nothing else and reports
    /// no refusal, even on a server that now announces it supports no subscription identifiers, so a subscription
    /// the call would have replaced stays as it was granted.
    /// </summary>
    /// <param name="filter">
    /// The filter of the cancelled subscribe: "a/+", which is remembered with an identifier, or "n/+", which is not
    /// remembered.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData("a/+")]
    [InlineData("n/+")]
    public async Task Reconnect_SessionPresent1AfterASubscribeCancelledBeforeItWasSent_SendsNothing(string filter)
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        int writes = first.WriteCount;
        using CancellationTokenSource cancel = new();
        await cancel.CancelAsync();
        Exception? thrown = await Record.ExceptionAsync(() =>
            harness.Client.SubscribeAsync(filter, MqttQoS.ExactlyOnce, 9, cancel.Token).AsTask().Within("The subscribe"));
        int writesAfterTheCall = first.WriteCount;
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresentNoSubscriptionIdentifiers);
        await harness.Log.WhenAsync("connected again");

        // Assert
        thrown.ShouldBeAssignableTo<OperationCanceledException>();
        writesAfterTheCall.ShouldBe(writes);
        ReconnectHarness.Packets(second.TakeWritten()).Count.ShouldBe(1);
        harness.Log.Events.ShouldNotContain(entry => entry.StartsWith("refused", StringComparison.Ordinal));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a grant whose SUBACK is handled only after a later connection has settled the session does not
    /// replace what is remembered: the replacement's SUBACK came, its connection ended before the client had noted
    /// the grant, and the connection that resumed the session subscribed to the filter again as it was remembered.
    /// The late grant is then reported as <see cref="MqttRequestStatus.ConnectionLost"/> and not remembered, so the
    /// client and the server's session hold the same subscription, which a later new session is subscribed with.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AndAGrantHandledAfterTheSubscribeAgain_KeepsWhatWasSubscribedAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        TaskCompletionSource answered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using ManualResetEventSlim release = new();
        harness.Client.SubscribeAnswered = () =>
        {
            answered.TrySetResult();
            release.Wait(ReconnectHarness.Timeout).ShouldBeTrue();
        };
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.Deliver(ReconnectHarness.SubAck(2, 0x02));
        await answered.Task.Within("The grant");
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");
        List<byte[]> resumed = ReconnectHarness.Packets(second.TakeWritten());

        // Act
        release.Set();
        MqttRequestResult late = await replace.AsTask().Within("The replacement");
        harness.Client.SubscribeAnswered = null;
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        third.Deliver(ClientPackets.ConnAckAccepted);
        await third.WhenWrittenAsync(2);

        // Assert
        resumed.Count.ShouldBe(2);
        resumed[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        late.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        late.IsSuccess.ShouldBeFalse();
        List<byte[]> rebuilt = ReconnectHarness.Packets(third.TakeWritten());
        rebuilt.Count.ShouldBe(2);
        rebuilt[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a grant handled after its connection ended, and before a later connection settles the session, is
    /// remembered as any grant is: the connection that resumes the session subscribes to the filter again with what
    /// the grant gave, and the application is told the subscribe succeeded.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AndAGrantHandledBeforeTheSubscribeAgain_SubscribesAgainWithTheGrant()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        TaskCompletionSource answered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using ManualResetEventSlim release = new();
        harness.Client.SubscribeAnswered = () =>
        {
            answered.TrySetResult();
            release.Wait(ReconnectHarness.Timeout).ShouldBeTrue();
        };
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.Deliver(ReconnectHarness.SubAck(2, 0x02));
        await answered.Task.Within("The grant");
        first.EndFromPeer();
        await harness.Log.WhenAsync("disconnected ConnectionLost");

        // Act
        release.Set();
        MqttRequestResult late = await replace.AsTask().Within("The replacement");
        harness.Client.SubscribeAnswered = null;
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);

        // Assert
        late.IsSuccess.ShouldBeTrue();
        List<byte[]> resumed = ReconnectHarness.Packets(second.TakeWritten());
        resumed.Count.ShouldBe(2);
        resumed[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.ExactlyOnce, subscriptionIdentifier: 9));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a subscription remembered without a Subscription Identifier, whose replacement with one had no
    /// answer, is subscribed again without one when the session is resumed, which removes the identifier the
    /// server may have taken.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAnIdentifierWasAddedWithoutAnAnswer_SubscribesAgainWithoutIt()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.AtLeastOnce, 7);
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        MqttRequestResult lost = await replace.AsTask().Within("The replacement");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");

        // Assert
        lost.Status.ShouldBe(MqttRequestStatus.ConnectionLost);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a replacement the server answered with a refusal leaves nothing uncertain: the earlier grant
    /// stands in the server and in what is remembered, so the resumed connection sends no SUBSCRIBE.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterAReplacementWasRefused_SubscribesNothing()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.Deliver(ReconnectHarness.SubAck(2, 0x87));
        MqttRequestResult refused = await replace.AsTask().Within("The replacement");
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again");
        List<byte[]> resumed = ReconnectHarness.Packets(second.TakeWritten());
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        third.Deliver(ClientPackets.ConnAckAccepted);
        await third.WhenWrittenAsync(2);

        // Assert: the session resumed with no SUBSCRIBE, and a new session is given the grant that stands.
        refused.IsSuccess.ShouldBeFalse();
        resumed.Count.ShouldBe(1);
        List<byte[]> rebuilt = ReconnectHarness.Packets(third.TakeWritten());
        rebuilt.Count.ShouldBe(2);
        rebuilt[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a new session after an unanswered replacement subscribes to each remembered filter once, as it
    /// is remembered, and that the session resumed after that subscribes to nothing: the new session left nothing
    /// uncertain.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent0AfterAReplacementHadNoAnswer_SubscribesOnceAsRemembered()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        await replace.AsTask().Within("The replacement");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckAccepted);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");
        List<byte[]> rebuilt = ReconnectHarness.Packets(second.TakeWritten());
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        third.Deliver(ClientPackets.ConnAckSessionPresent);
        await harness.Log.WhenAsync("connected again", 2);

        // Assert
        rebuilt.Count.ShouldBe(2);
        rebuilt[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        ReconnectHarness.Packets(third.TakeWritten()).Count.ShouldBe(1);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a filter being made certain again stays uncertain when the connection ends before its SUBACK:
    /// the next connection that resumes the session subscribes to it again.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AfterTheSubscribeAgainWasCutShort_SubscribesAgainOnTheNext()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        await replace.AsTask().Within("The replacement");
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
        bool connectedBeforeTheAnswer = harness.Log.Events.Contains("connected again");
        third.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");

        // Assert
        connectedBeforeTheAnswer.ShouldBeFalse();
        List<byte[]> packets = ReconnectHarness.Packets(third.TakeWritten());
        packets.Count.ShouldBe(2);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a filter the server refuses when it is made certain again is reported with
    /// <c>OnSubscriptionRefused</c>, forgotten, and unsubscribed on that connection before <c>OnConnected</c>,
    /// since the session still keeps a subscription to it.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1AndTheSubscribeAgainIsRefused_ForgetsAndUnsubscribes()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        int writes = first.WriteCount;
        ValueTask<MqttRequestResult> replace = harness.Client.SubscribeAsync("a/+", MqttQoS.ExactlyOnce, 9);
        await first.WhenWrittenAsync(writes + 1);
        first.EndFromPeer();
        await replace.AsTask().Within("The replacement");
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresent);
        await second.WhenWrittenAsync(2);
        second.Deliver(ReconnectHarness.SubAck(1, 0x87));
        await harness.Log.WhenAsync("connected again");

        // Assert
        harness.Log.Events.ShouldBe(
        [
            "connected first",
            "disconnected ConnectionLost",
            "refused a/+ NotAuthorized",
            "connected again",
        ]);
        List<byte[]> packets = ReconnectHarness.Packets(second.TakeWritten());
        packets.Count.ShouldBe(3);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        packets[2].ShouldBe(ReconnectHarness.Unsubscribe(2, "a/+"));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a server which resumes the whole session and now announces that it supports no subscription
    /// identifiers refuses nothing: no SUBSCRIBE is made, so nothing is reported and the subscription stays
    /// remembered with its identifier, which a later new session is subscribed with.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionPresent1FromAServerWithoutSubscriptionIdentifiers_ReportsNothing()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);

        // Act
        second.Deliver(ClientPackets.ConnAckSessionPresentNoSubscriptionIdentifiers);
        await harness.Log.WhenAsync("connected again");
        List<byte[]> resumed = ReconnectHarness.Packets(second.TakeWritten());
        second.EndFromPeer();
        await harness.AdvanceAsync(s_initial * 2);
        MemoryLink third = await harness.LinkAsync(3);
        third.Deliver(ClientPackets.ConnAckAccepted);
        await third.WhenWrittenAsync(2);

        // Assert
        resumed.Count.ShouldBe(1);
        harness.Log.Events.ShouldNotContain(entry => entry.StartsWith("refused", StringComparison.Ordinal));
        List<byte[]> rebuilt = ReconnectHarness.Packets(third.TakeWritten());
        rebuilt.Count.ShouldBe(2);
        rebuilt[1].ShouldBe(ReconnectHarness.Subscribe(1, "a/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7));
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves what a session that was being rebuilt does on a server that now announces it supports no subscription
    /// identifiers: the filter remembered with one is not sent, is reported once with <c>OnSubscriptionRefused</c>
    /// and forgotten, and is unsubscribed on that connection, since the session keeps the subscription the cut-short
    /// rebuild made; the filter without one beside it is subscribed again and stays.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Reconnect_SessionBeingRebuiltOnAServerWithoutSubscriptionIdentifiers_ForgetsOnlyTheIdentified()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: s_interval);
        MemoryLink first = await harness.StartConnectedAsync();
        await harness.SubscribeAsync(first, "a/+", MqttQoS.AtLeastOnce, 1, subscriptionIdentifier: 7);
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
        third.Deliver(ClientPackets.ConnAckSessionPresentNoSubscriptionIdentifiers);
        await third.WhenWrittenAsync(2);
        third.Deliver(ReconnectHarness.SubAck(1, 0x01));
        await harness.Log.WhenAsync("connected again");

        // Assert
        harness.Log.Events.ShouldBe(
        [
            "connected first",
            "disconnected ConnectionLost",
            "refused a/+ UnspecifiedError",
            "connected again",
        ]);
        List<byte[]> packets = ReconnectHarness.Packets(third.TakeWritten());
        packets.Count.ShouldBe(3);
        packets[1].ShouldBe(ReconnectHarness.Subscribe(1, "b/+", MqttQoS.AtLeastOnce));
        packets[2].ShouldBe(ReconnectHarness.Unsubscribe(2, "a/+"));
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
        OrderedDictionary<string, RememberedSubscription> subscriptions = new(StringComparer.Ordinal)
        {
            ["a/+"] = new RememberedSubscription(MqttQoS.AtLeastOnce),
            ["b/+"] = new RememberedSubscription(MqttQoS.AtMostOnce, SubscriptionIdentifier: 7),
            ["c/+"] = new RememberedSubscription(MqttQoS.ExactlyOnce),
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
    /// Proves which filters are noted as unconfirmed when a connection ends: each remembered filter with a request
    /// the server did not answer, once, and none that is not remembered; with no such filter no list is made.
    /// </summary>
    [Fact]
    public void UnconfirmedFilters_RememberedAndOtherUnansweredFilters_HoldsEachRememberedOneOnce()
    {
        // Arrange
        OrderedDictionary<string, RememberedSubscription> subscriptions = new(StringComparer.Ordinal)
        {
            ["a/+"] = new RememberedSubscription(MqttQoS.AtLeastOnce),
            ["b/+"] = new RememberedSubscription(MqttQoS.AtMostOnce, SubscriptionIdentifier: 7),
            ["c/+"] = new RememberedSubscription(MqttQoS.ExactlyOnce),
        };
        Dictionary<string, int> unanswered = new(StringComparer.Ordinal) { ["c/+"] = 2, ["d/+"] = 1, ["a/+"] = 1 };
        Dictionary<string, int> notRemembered = new(StringComparer.Ordinal) { ["d/+"] = 1 };

        // Act
        List<string>? unconfirmed = MqttWireReconnectingClient.UnconfirmedFilters(subscriptions, unanswered);
        List<string>? none = MqttWireReconnectingClient.UnconfirmedFilters(subscriptions, notRemembered);
        List<string>? nothing = MqttWireReconnectingClient.UnconfirmedFilters(subscriptions, unanswered: null);

        // Assert
        unconfirmed.ShouldNotBeNull().ShouldBe(["c/+", "a/+"], ignoreOrder: true);
        none.ShouldBeNull();
        nothing.ShouldBeNull();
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
