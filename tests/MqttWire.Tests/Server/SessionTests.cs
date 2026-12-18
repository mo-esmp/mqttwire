using System.Globalization;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of sessions across a reconnect on the server (the design of sessions, 4): a session is kept while its client
/// is away, resumed by a CONNECT with Clean Start 0, sent again what was in flight, ended by a clean start, its
/// expiry, a bound, the host or the stop, and never made for a client that asks for none or a server that grants none.
/// </summary>
public sealed class SessionTests
{
    /// <summary>
    /// The CONNACK that accepts a resumption: Session Present 1, and the server's usual properties.
    /// </summary>
    private static readonly byte[] s_connAckSessionPresent = Hex.Parse("20 08 01 00 05 21 01 00 29 00");

    /// <summary>
    /// Proves that a client that asks for a session gets one, which is kept when its link is lost: no
    /// <c>OnClosed</c> is called, the handle stays the one the server finds for the client id, and it is no longer
    /// connected.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectionLost_SessionAskedFor_KeepsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();

        // Act
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Server.TryGetConnection("c1", out MqttWireConnection? found).ShouldBeTrue();
        found.ShouldBeSameAs(handle);
        handle.IsConnected.ShouldBeFalse();
        handle.SessionPresent.ShouldBeFalse();
        harness.Server.Registry.AwayCount.ShouldBe(1);
        harness.Server.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a CONNECT with Clean Start 0 resumes the session: the CONNACK says Session Present 1, the host sees
    /// <c>SessionPresent</c> in <c>OnAdmit</c> and gets <c>OnClosed(SessionResumed)</c> for the new connection, the
    /// message parked while the client was away is written behind the CONNACK, and the handle is connected again.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_CleanStart0WithAnAwaySession_ResumesItAndSendsWhatWasParked()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        MqttSendResult parked = handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce);
        bool sawSessionPresent = false;
        harness.Handler.Admit = (connection, _) =>
        {
            sawSessionPresent = connection.SessionPresent;
            return MqttAdmitResult.Accepted;
        };

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] written = second.TakeWritten();

        // Assert
        parked.ShouldBe(MqttSendResult.Taken);
        sawSessionPresent.ShouldBeTrue();
        written.ShouldBe([.. s_connAckSessionPresent, .. ServerPackets.Delivery(MqttQoS.AtLeastOnce, 1, "m1"u8)]);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 SessionResumed"]);
        handle.IsConnected.ShouldBeTrue();
        harness.Server.Registry.AwayCount.ShouldBe(0);
        harness.Server.TryGetConnection("c1", out MqttWireConnection? found).ShouldBeTrue();
        found.ShouldBeSameAs(handle);
    }

    /// <summary>
    /// Proves that a message sent while the session's link is ending, for a reason that keeps the session, is parked
    /// in the session rather than refused, and is written on the link that resumes it.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task TrySend_WhileTheLinkEndsKeepingTheSession_ParksTheMessage()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Deliver(ServerPackets.Disconnect(MqttReasonCode.Success));

        // Act
        MqttSendResult result = handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce);
        first.Link.EndFromPeer();
        await first.RunEnded();
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] written = second.TakeWritten();

        // Assert
        result.ShouldBe(MqttSendResult.Taken);
        written.ShouldBe([.. s_connAckSessionPresent, .. ServerPackets.Delivery(MqttQoS.AtLeastOnce, 1, "m1"u8)]);
    }

    /// <summary>
    /// Proves that the subscriptions stay with the session: a PUBLISH and a SUBSCRIBE on the resumed link reach the
    /// host with the handle it had, not with the new connection.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Publish_OnAResumedLink_ReachesTheHostWithTheHandle()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        _ = second.TakeWritten();
        MqttWireConnection? publishedOn = null;
        harness.Handler.Publish = (MqttWireConnection connection, in MqttPublish _) =>
        {
            publishedOn = connection;
            return MqttPublishResult.Accepted;
        };

        // Act
        second.Deliver(ServerPackets.Delivery("hi"u8));
        second.Deliver(ServerPackets.Subscribe);

        // Assert
        publishedOn.ShouldBeSameAs(handle);
        second.TakeWritten().ShouldBe(ServerPackets.SubAckGrantedQoS1);
    }

    /// <summary>
    /// Proves that the deliveries in flight are sent again after the CONNACK of the resumption, in MQTT's order: the
    /// PUBREL of a QoS 2 delivery past its PUBREC first, then the QoS 1 delivery that had no PUBACK, with DUP 1 and
    /// its first packet identifier, then what waited.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_Resumption_SendsPubRelThenDupPublishesThenWhatWaited()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        handle.TrySend(ServerHarness.Topic, "q2"u8.ToArray(), MqttQoS.ExactlyOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "q1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        first.Deliver(ServerPackets.PubRec(1));
        _ = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();
        handle.TrySend(ServerHarness.Topic, "q0"u8.ToArray(), MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] written = second.TakeWritten();

        // Assert
        byte[] dup = ServerPackets.Delivery(MqttQoS.AtLeastOnce, 2, "q1"u8);
        dup[0] |= 0x08;
        written.ShouldBe([.. s_connAckSessionPresent, .. ServerPackets.PubRel(1), .. dup, .. ServerPackets.Delivery("q0"u8)]);
    }

    /// <summary>
    /// Proves that the acknowledgements of the deliveries sent again end their exchanges on the new link, and that a
    /// new delivery then takes a fresh packet identifier.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Acknowledgement_OfADeliverySentAgain_EndsItsExchange()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        handle.TrySend(ServerHarness.Topic, "q1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        _ = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        _ = second.TakeWritten();

        // Act
        second.Deliver(ServerPackets.PubAck(1));
        MqttSendResult sent = handle.TrySend(ServerHarness.Topic, "next"u8.ToArray(), MqttQoS.AtLeastOnce);

        // Assert
        sent.ShouldBe(MqttSendResult.Taken);
        second.TakeWritten().ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, 2, "next"u8));
        second.Connection.ShouldNotBeNull().GetCounts().DeliveryRecords.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a CONNECT with Clean Start 1 takes the client id over from an away session: the session ends, the
    /// host is told <c>TakenOver</c> for its handle, and the new connection starts with Session Present 0.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_CleanStart1WithAnAwaySession_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: true));
        byte[] written = second.TakeWritten();

        // Assert
        written.ShouldBe(ServerPackets.ConnAck);
        (await closed.Within("OnClosed of the session taken over")).ShouldBe(MqttCloseReason.TakenOver);
        handle.TrySend(ServerHarness.Topic, "m2"u8.ToArray(), MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.NotOpen);
        harness.Server.Registry.AwayCount.ShouldBe(0);
        harness.Server.TryGetConnection("c1", out MqttWireConnection? found).ShouldBeTrue();
        found.ShouldNotBeSameAs(handle);
    }

    /// <summary>
    /// Proves that a session nobody comes back for expires: once its interval has passed, the sweep ends it, the host
    /// is told <c>SessionExpired</c>, the client id is free, and a send is refused.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Sweep_AwaySessionPastItsInterval_ExpiresIt()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true, expiry: 3);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        harness.Advance(TimeSpan.FromSeconds(2));
        bool keptBefore = harness.Server.TryGetConnection("c1", out _);
        harness.Advance(TimeSpan.FromSeconds(2));

        // Assert
        keptBefore.ShouldBeTrue();
        (await closed.Within("OnClosed of the expired session")).ShouldBe(MqttCloseReason.SessionExpired);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
        harness.Server.Registry.AwayCount.ShouldBe(0);
        handle.TrySend(ServerHarness.Topic, "m"u8.ToArray(), MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.NotOpen);
    }

    /// <summary>
    /// Proves that an expired session is not resumed: a CONNECT with Clean Start 0 after the expiry starts empty, with
    /// Session Present 0.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_CleanStart0AfterTheExpiry_StartsEmpty()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true, expiry: 1);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);
        harness.Advance(TimeSpan.FromSeconds(4));
        await closed.Within("OnClosed of the expired session");

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false, expiry: 1));

        // Assert
        second.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        second.Connection.ShouldNotBeNull().SessionPresent.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a message that would pass <see cref="MqttWireServerOptions.MaxOutgoingMessages"/> while the client
    /// is away is not taken and ends the session, with <c>OutgoingLimitPassed</c>.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task TrySend_AwayPastMaxOutgoingMessages_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness(static options => options.MaxOutgoingMessages = 2);
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        MqttSendResult one = handle.TrySend(ServerHarness.Topic, "1"u8.ToArray(), MqttQoS.AtMostOnce);
        MqttSendResult two = handle.TrySend(ServerHarness.Topic, "2"u8.ToArray(), MqttQoS.AtMostOnce);
        MqttSendResult three = handle.TrySend(ServerHarness.Topic, "3"u8.ToArray(), MqttQoS.AtMostOnce);

        // Assert
        one.ShouldBe(MqttSendResult.Taken);
        two.ShouldBe(MqttSendResult.Taken);
        three.ShouldBe(MqttSendResult.Evicted);
        (await closed.Within("OnClosed of the session past its bound")).ShouldBe(MqttCloseReason.OutgoingLimitPassed);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a message too large for the Maximum Packet Size the client last announced is refused while it is
    /// away, and ends the session with <c>MessageTooLargeToSend</c>.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task TrySend_AwayTooLargeForTheClient_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = harness.Accept();
        first.Deliver(ServerPackets.BuildConnect(flags: 0x02,
            properties: [0x11, 0x00, 0x00, 0x00, 0x3C, 0x27, 0x00, 0x00, 0x10, 0x00], payload: ServerPackets.Field("c1"u8)));
        _ = first.TakeWritten();
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        MqttSendResult sent = handle.TrySend(ServerHarness.Topic, new byte[5_000], MqttQoS.AtMostOnce);

        // Assert
        sent.ShouldBe(MqttSendResult.TooLarge);
        (await closed.Within("OnClosed of the session")).ShouldBe(MqttCloseReason.MessageTooLargeToSend);
    }

    /// <summary>
    /// Proves that the host's <c>Close</c> on the handle of an away session ends the session at once, with
    /// <c>OnClosed(ClosedByHost)</c> called on the thread pool.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Close_AwaySession_EndsIt()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        handle.Close(MqttReasonCode.AdministrativeAction);

        // Assert
        (await closed.Within("OnClosed of the closed session")).ShouldBe(MqttCloseReason.ClosedByHost);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the host's <c>Close</c> on a connected session ends the session with its link: no session is kept.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Close_ConnectedSession_EndsTheSessionWithTheLink()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();

        // Act
        handle.Close(MqttReasonCode.AdministrativeAction);
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ClosedByHost"]);
        harness.Server.Registry.AwayCount.ShouldBe(0);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a DISCONNECT with a Session Expiry Interval of 0 ends the session with the link, reported as
    /// <c>ClientDisconnected</c>.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Disconnect_SessionExpiry0_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);

        // Act
        first.Deliver([0xE0, 0x07, 0x00, 0x05, 0x11, 0x00, 0x00, 0x00, 0x00]);
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ClientDisconnected"]);
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a run that a bug ended keeps the session the CONNECT asked for, as a lost connection does, and
    /// that no <c>OnClosed</c> is called.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task RunFaults_WithASession_KeepsIt()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);

        // Act
        first.Link.FailReads(new InvalidOperationException("A bug."));
        await first.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Server.Registry.AwayCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a plain DISCONNECT keeps the session the CONNECT asked for.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Disconnect_WithoutSessionExpiry_KeepsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);

        // Act
        first.Deliver(ServerPackets.Disconnect(MqttReasonCode.Success));
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Server.Registry.AwayCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a DISCONNECT that asks for a session after a CONNECT that asked for none is a protocol error
    /// (MQTT-3.14.2-2).
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Disconnect_SessionExpiryAfterAConnectWithout_IsAProtocolError()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = harness.Connect();

        // Act
        first.Deliver([0xE0, 0x07, 0x00, 0x05, 0x11, 0x00, 0x00, 0x00, 0x3C]);
        await first.RunEnded();

        // Assert
        first.TakeWritten().ShouldBe(ServerPackets.Disconnect(MqttReasonCode.ProtocolError));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ProtocolError"]);
    }

    /// <summary>
    /// Proves that a client that comes back while the server still holds its old link resumes all the same: the old
    /// link is closed with <c>0x8E</c>, keeps the session until its run ends, and the new link takes it over then,
    /// with Session Present 1 and the delivery that was in flight sent again.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_ResumptionWhileTheOldLinkIsConnected_MovesTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        handle.TrySend(ServerHarness.Topic, "q1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        _ = first.TakeWritten();

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] writtenToFirst = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();
        await second.Link.WhenWrittenAsync(1).Within("The CONNACK");
        await second.WhenSendPathIdleAsync();

        // Assert
        writtenToFirst.ShouldBe(ServerPackets.Disconnect(MqttReasonCode.SessionTakenOver));
        byte[] dup = ServerPackets.Delivery(MqttQoS.AtLeastOnce, 1, "q1"u8);
        dup[0] |= 0x08;
        second.TakeWritten().ShouldBe([.. s_connAckSessionPresent, .. dup]);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 SessionResumed"]);
        handle.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the server's stop ends every away session with <c>ServerStopping</c>, and waits for its report.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task StopAsync_AwaySession_EndsItAndWaitsForItsReport()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Act
        await harness.Server.StopAsync().Within("The stop");

        // Assert
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ServerStopping"]);
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the sweep ends a large batch of away sessions that expire together, after one taken from the front
    /// of the registry's list of away sessions has had the last put in its place: every other session ends with
    /// <c>SessionExpired</c>, and the resumed one stays.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Sweep_ManyAwaySessionsAfterOneResumed_ExpiresEveryOther()
    {
        // Arrange
        const int Count = 300;
        ServerHarness harness = CreateHarness();
        await AwayAsync(harness, Count, expiry: 3);
        int expired = 0;
        TaskCompletionSource allExpired = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (_, reason) =>
        {
            if (reason == MqttCloseReason.SessionExpired && Interlocked.Increment(ref expired) == Count - 1)
            {
                allExpired.TrySetResult();
            }
        };
        TestConnection resumed = harness.Accept();
        resumed.Deliver(ConnectFor(cleanStart: false, expiry: 3, clientId: "c0"));

        // Act
        harness.Advance(TimeSpan.FromSeconds(4));
        await allExpired.Task.Within("The expiry of the other sessions");

        // Assert
        resumed.Connection.ShouldNotBeNull().SessionPresent.ShouldBeTrue();
        harness.Server.Registry.AwayCount.ShouldBe(0);
        harness.Server.TryGetConnection("c0", out _).ShouldBeTrue();
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
        harness.Server.TryGetConnection("c299", out _).ShouldBeFalse();
        Volatile.Read(ref expired).ShouldBe(Count - 1);
    }

    /// <summary>
    /// Proves that the server's stop ends a large batch of away sessions, each with <c>ServerStopping</c>.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task StopAsync_ManyAwaySessions_EndsEveryOne()
    {
        // Arrange
        const int Count = 300;
        ServerHarness harness = CreateHarness();
        await AwayAsync(harness, Count, expiry: 60);

        // Act
        await harness.Server.StopAsync().Within("The stop");

        // Assert
        harness.ClosedCalls().Count(call => call.EndsWith(" ServerStopping", StringComparison.Ordinal)).ShouldBe(Count);
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Connects clients <c>c0</c> to <c>c</c><paramref name="count"/> - 1 with a session each, and ends every link,
    /// which leaves their sessions away.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="count">
    /// How many clients.
    /// </param>
    /// <param name="expiry">
    /// Their Session Expiry Interval, in seconds.
    /// </param>
    /// <returns>
    /// A task that completes once every session is away.
    /// </returns>
    private static async Task AwayAsync(ServerHarness harness, int count, uint expiry)
    {
        for (int i = 0; i < count; i++)
        {
            TestConnection connection = ConnectWithSession(harness, cleanStart: true, expiry,
                clientId: string.Create(CultureInfo.InvariantCulture, $"c{i}"));
            connection.Link.EndFromPeer();
            await connection.RunEnded();
        }

        harness.Server.Registry.AwayCount.ShouldBe(count);
    }

    /// <summary>
    /// Proves that a Session Expiry Interval over the server's cap is capped, and the CONNACK says the one the server
    /// uses.
    /// </summary>
    [Fact]
    public void Connect_SessionExpiryOverTheCap_ConnAckSaysTheCap()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection connection = harness.Accept();

        // Act
        connection.Deliver(ConnectFor(cleanStart: true, expiry: 7_200));

        // Assert
        connection.TakeWritten().ShouldBe(Hex.Parse("20 0D 00 00 0A 11 00 00 0E 10 21 01 00 29 00"));
    }

    /// <summary>
    /// Proves that a server that grants no session keeps none: a client that asks for one is told 0, and its lost
    /// link ends as a connection without a session does.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectionLost_ServerGrantsNoSession_EndsTheConnection()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        TestConnection connection = harness.Accept();
        connection.Deliver(ConnectFor(cleanStart: false));
        byte[] connAck = connection.TakeWritten();

        // Act
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        connAck.ShouldBe(ServerPackets.ConnAckSessionExpiry0);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ConnectionLost"]);
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the host's <c>OnConnectAsync</c> is told the CONNECT's Clean Start and Session Expiry Interval.
    /// </summary>
    [Fact]
    public void OnConnectAsync_SessionRequest_IsInTheRequest()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        MqttConnectRequest? seen = null;
        harness.Handler.Connect = (request, _) =>
        {
            seen = request;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.Deliver(ConnectFor(cleanStart: false, expiry: 90));

        // Assert
        seen.ShouldNotBeNull().CleanStart.ShouldBeFalse();
        seen.SessionExpiryInterval.ShouldBe(TimeSpan.FromSeconds(90));
    }

    /// <summary>
    /// Proves that what waits on a link that ends leaves the server's total when the link begins to close, and counts
    /// in it once more when a link resumes the session, until it has been written: the total ends at 0, not at what
    /// was parked.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Resume_WhatWaitedWhenTheLinkEnded_CountsOnceInTheServersTotal()
    {
        // Arrange
        ServerHarness harness = CreateHarness(static options => options.MaxTotalOutgoingBytes = 1_048_576);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.HoldWrites();
        handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "m2"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "m3"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        long whileWaiting = budget.Total;

        // Act
        first.CompleteHeldWrites(new IOException("The link failed."));
        first.Link.EndFromPeer();
        await first.RunEnded();
        long whileAway = budget.Total;
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        _ = second.TakeWritten();
        await second.WhenSendPathIdleAsync();

        // Assert
        whileWaiting.ShouldBeGreaterThan(0);
        whileAway.ShouldBe(0);
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves what credit a session's link holds in the server's total: the link that ends gives the chunk it took
    /// back with what waited for it when it begins to close, so that the parked session holds none; and the link
    /// that resumes the session brings what was parked into the total as the bytes that wait again, and takes no
    /// credit with them.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Resume_LinkHeldCreditWhenItEnded_LeavesNoneBehindAndTheNewLinkTakesNone()
    {
        // Arrange
        ServerHarness harness = CreateHarness(static options => options.MaxTotalOutgoingBytes = 1_048_576);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.HoldWrites();
        handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "m2"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "m3"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        long whileWaiting = budget.Total;
        int creditOfTheFirst = handle.CreditBytesNow;

        // Act
        first.CompleteHeldWrites(new IOException("The link failed."));
        first.Link.EndFromPeer();
        await first.RunEnded();
        long whileAway = budget.Total;
        int creditLeftBehind = handle.CreditBytesNow;
        TestConnection second = harness.Accept();
        second.Link.HoldWrites();
        second.Deliver(ConnectFor(cleanStart: false));
        MqttWireConnection resumed = second.Connection.ShouldNotBeNull();
        long whileResumed = budget.Total;
        int queued = resumed.QueuedBytesNow;
        int creditOfTheSecond = resumed.CreditBytesNow;
        second.CompleteHeldWrites();
        await second.WhenSendPathIdleAsync();

        // Assert
        whileWaiting.ShouldBe(OutgoingBudget.ChunkBytes);
        creditOfTheFirst.ShouldBeGreaterThan(0);
        whileAway.ShouldBe(0);
        creditLeftBehind.ShouldBe(0);
        queued.ShouldBeGreaterThan(0);
        whileResumed.ShouldBe(queued);
        creditOfTheSecond.ShouldBe(0);
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a delivery or an answer that a connection's credit covers still asks for room while what a
    /// resumed session brought has the total past its limit: the relief takes the credit back and evicts, so that
    /// what waits on all connections together does not grow past the limit.
    /// </summary>
    /// <param name="answer">
    /// Whether a SUBACK or a delivery asks for the last bytes.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Resume_OtherLinkHasUnusedCredit_ReclaimsBeforeItQueuesMore(bool answer)
    {
        // Arrange
        const int Limit = 65_536;
        ServerHarness harness = CreateHarness(static options =>
        {
            options.MaxOutgoingBytes = Limit;
            options.MaxTotalOutgoingBytes = Limit;
        });
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection other = harness.Connect("other");
        MqttWireConnection sender = other.Connection.ShouldNotBeNull();
        other.Link.HoldWrites();
        sender.TrySend(ServerHarness.Topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        sender.TrySend(ServerHarness.Topic, new byte[5_000], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        sender.CreditBytesNow.ShouldBe(11_381);
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        int parked = answer ? Limit - 5_003 : 55_000;
        handle.TrySend(ServerHarness.Topic, new byte[parked - 3], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        TestConnection resumed = harness.Accept();
        resumed.Link.HoldWrites();
        resumed.Deliver(ConnectFor(cleanStart: false));
        budget.Total.ShouldBe(OutgoingBudget.ChunkBytes + (long)parked);
        resumed.Connection.ShouldNotBeNull().QueuedBytesNow.ShouldBe(parked);

        // Act
        if (answer)
        {
            other.Deliver(ServerPackets.Subscribe);
        }
        else
        {
            sender.TrySend(ServerHarness.Topic, new byte[10_000], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        }

        // Assert
        resumed.Link.IsAborted.ShouldBeTrue();
        sender.StateNow.ShouldBe(ConnectionState.Active);
        sender.QueuedBytesNow.ShouldBe(5_003 + (answer ? ServerPackets.SubAckGrantedQoS1.Length : 10_003));
        budget.Total.ShouldBe((long)sender.QueuedBytesNow + sender.CreditBytesNow);
        budget.Total.ShouldBeLessThanOrEqualTo((long)Limit);
    }

    /// <summary>
    /// Proves that the messages a session keeps for its deliveries in flight count in
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> when the link ends: a session that would park more ends
    /// with <see cref="MqttCloseReason.OutgoingLimitPassed"/> instead of being kept.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectionLost_InFlightMessagesPastMaxOutgoingBytes_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness(static options => options.MaxOutgoingBytes = 65_536);
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        for (int i = 0; i < 3; i++)
        {
            handle.TrySend(ServerHarness.Topic, new byte[30_000], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        }

        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        (await closed.Within("OnClosed of the session past its bound")).ShouldBe(MqttCloseReason.OutgoingLimitPassed);
        harness.Server.Registry.AwayCount.ShouldBe(0);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a message sent while the session's link ends counts what the link still holds in the bounds: past
    /// <see cref="MqttWireServerOptions.MaxOutgoingMessages"/> with the link's waiting deliveries it is refused, and
    /// the session ends with the link.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task TrySend_WhileTheLinkEndsHoldingMaxOutgoingMessages_EndsTheSession()
    {
        // Arrange
        ServerHarness harness = CreateHarness(static options => options.MaxOutgoingMessages = 1);
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.HoldWrites();
        handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "m2"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        first.Deliver(ServerPackets.Disconnect(MqttReasonCode.Success));
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);

        // Act
        MqttSendResult result = handle.TrySend(ServerHarness.Topic, "m3"u8.ToArray(), MqttQoS.AtLeastOnce);
        first.CompleteHeldWrites();
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        result.ShouldBe(MqttSendResult.Evicted);
        (await closed.Within("OnClosed of the session past its bound")).ShouldBe(MqttCloseReason.OutgoingLimitPassed);
        harness.Server.Registry.AwayCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client that resumes with a smaller Maximum Packet Size than the link before it is not sent what
    /// is now too large for it (MQTT 5, 3.1.2.25): a delivery in flight and a parked message that are too large are
    /// dropped, and a parked message that fits is sent.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_SmallerMaximumPacketSize_DropsWhatIsTooLargeForIt()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        handle.TrySend(ServerHarness.Topic, new byte[5_000], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        first.Link.EndFromPeer();
        await first.RunEnded();
        handle.TrySend(ServerHarness.Topic, new byte[5_000], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, "s"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false, maxPacketSize: 4_096));
        byte[] written = second.TakeWritten();

        // Assert
        written.ShouldBe([.. s_connAckSessionPresent, .. ServerPackets.Delivery(MqttQoS.AtLeastOnce, 2, "s"u8)]);
        handle.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a delivery of a session is sent again with the Subscription Identifier it was first sent with
    /// (MQTT 5, 3.8.4), whatever the host sends with since: a QoS 2 delivery past its PUBREC is its PUBREL alone, a
    /// QoS 2 delivery before its PUBREC and a QoS 1 delivery are sent with DUP 1, their first packet identifier and
    /// the identifier 127 they were given, and a message parked afterwards, for the subscription as it now is, is
    /// sent with 128.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_ResumptionOfDeliveriesWithSubscriptionIdentifiers_SendsEachAgainWithItsFirst()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        Send(handle, "a"u8, MqttQoS.ExactlyOnce, 127);
        Send(handle, "b"u8, MqttQoS.ExactlyOnce, 127);
        Send(handle, "c"u8, MqttQoS.AtLeastOnce, 127);
        byte[] firstSent = first.TakeWritten();
        first.Deliver(ServerPackets.PubRec(1));
        _ = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Send(handle, "d"u8, MqttQoS.AtLeastOnce, 128);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] written = second.TakeWritten();

        // Assert
        byte[] b = ServerPackets.BuildPublish(MqttQoS.ExactlyOnce, "a/b"u8, 2, [0x0B, 0x7F], "b"u8);
        byte[] c = ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, 3, [0x0B, 0x7F], "c"u8);
        firstSent.ShouldBe(
            [.. ServerPackets.BuildPublish(MqttQoS.ExactlyOnce, "a/b"u8, 1, [0x0B, 0x7F], "a"u8), .. b, .. c]);
        b[0] |= 0x08;
        c[0] |= 0x08;
        written.ShouldBe(
        [
            .. s_connAckSessionPresent,
            .. ServerPackets.PubRel(1),
            .. b,
            .. c,
            .. ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, 4, [0x0B, 0x80, 0x01], "d"u8),
        ]);

        static void Send(MqttWireConnection handle, ReadOnlySpan<byte> payload, MqttQoS qos, uint identifier) =>
            handle.TrySend(ServerHarness.Topic, payload.ToArray(), qos, retain: false, expiresIn: null,
                properties: default, identifier).ShouldBe(MqttSendResult.Taken);
    }

    /// <summary>
    /// Proves that the Subscription Identifier counts when a kept message is judged against the Maximum Packet Size
    /// of the link that resumes the session: of three parked QoS 1 messages, the one whose packet is 4,098 bytes
    /// with its identifier is dropped, and the one of 4,096 bytes with its identifier and the one of 4,096 bytes
    /// without an identifier are sent.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_SmallerMaximumPacketSize_CountsTheSubscriptionIdentifierOfWhatWasParked()
    {
        // Arrange: a fixed header of 3 bytes, the topic's 5, the packet identifier's 2 and the property length's 1.
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        byte[] large = ServerPackets.Letters('x', 4_085);
        byte[] small = ServerPackets.Letters('y', 4_083);
        handle.TrySend(ServerHarness.Topic, large, MqttQoS.AtLeastOnce, retain: false, expiresIn: null,
            properties: default, subscriptionIdentifier: 7).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, small, MqttQoS.AtLeastOnce, retain: false, expiresIn: null,
            properties: default, subscriptionIdentifier: 7).ShouldBe(MqttSendResult.Taken);
        handle.TrySend(ServerHarness.Topic, large, MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false, maxPacketSize: 4_096));
        byte[] written = second.TakeWritten();

        // Assert
        byte[] withIdentifier = ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, 1, [0x0B, 0x07], small);
        byte[] withoutIdentifier = ServerPackets.Delivery(MqttQoS.AtLeastOnce, 2, large);
        withIdentifier.Length.ShouldBe(4_096);
        withoutIdentifier.Length.ShouldBe(4_096);
        written.ShouldBe([.. s_connAckSessionPresent, .. withIdentifier, .. withoutIdentifier]);
        handle.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a session whose interval has passed is not resumed though the sweep has not reached it yet: the
    /// CONNECT with Clean Start 0 gets Session Present 0, and the host is told the old session expired.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_CleanStart0PastTheIntervalBeforeTheSweep_StartsEmpty()
    {
        // Arrange
        ServerHarness harness = CreateHarness();
        TestConnection first = ConnectWithSession(harness, cleanStart: true, expiry: 1);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        first.Link.EndFromPeer();
        await first.RunEnded();
        Task<MqttCloseReason> closed = WhenClosed(harness, handle);
        harness.Advance(TimeSpan.FromMilliseconds(1_500));
        bool keptBefore = harness.Server.TryGetConnection("c1", out _);

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false, expiry: 1));

        // Assert
        keptBefore.ShouldBeTrue();
        second.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        second.Connection.ShouldNotBeNull().SessionPresent.ShouldBeFalse();
        (await closed.Within("OnClosed of the expired session")).ShouldBe(MqttCloseReason.SessionExpired);
    }

    /// <summary>
    /// Proves that a QoS 1 or 2 delivery whose encoding throws on a connection with a session, after its exchange
    /// record was taken, is held nowhere once <c>TrySend</c> has answered <see cref="MqttSendResult.NotOpen"/>: the
    /// fault keeps the session, and the link that resumes it is sent nothing of the message. Before the record was
    /// taken back, the session parked it and sent it again with DUP 1, so a message the host was told was not taken
    /// reached the client anyway (the design of shared subscriptions, 5).
    /// </summary>
    /// <param name="qos">
    /// The QoS of the delivery.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData(MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce)]
    public async Task TrySend_EncodingThrowsOnASession_HoldsNothingForTheResumedLink(MqttQoS qos)
    {
        // Arrange
        ThrowingPool pool = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), pool);
        TestConnection first = ConnectWithSession(harness, cleanStart: true);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        pool.ThrowOnRent(which: 1);

        // Act
        MqttSendResult result = handle.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), qos);
        await first.RunEnded();
        TestConnection second = harness.Accept();
        second.Deliver(ConnectFor(cleanStart: false));
        byte[] written = second.TakeWritten();

        // Assert
        result.ShouldBe(MqttSendResult.NotOpen);
        pool.HasThrown.ShouldBeTrue();
        written.ShouldBe(s_connAckSessionPresent);
        handle.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Creates a harness whose server keeps sessions for up to an hour.
    /// </summary>
    /// <param name="configure">
    /// Further options, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness CreateHarness(Action<MqttWireServerOptions>? configure = null) =>
        ServerHarness.Create(options =>
        {
            options.MaxSessionExpiryInterval = TimeSpan.FromHours(1);
            configure?.Invoke(options);
        });

    /// <summary>
    /// Builds the CONNECT of a client, <c>c1</c> by default, with a Session Expiry Interval.
    /// </summary>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <param name="expiry">
    /// The Session Expiry Interval, in seconds.
    /// </param>
    /// <param name="maxPacketSize">
    /// The Maximum Packet Size the client asks for, or 0 for none.
    /// </param>
    /// <param name="clientId">
    /// The client id, ASCII.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectFor(bool cleanStart, uint expiry = 60, uint maxPacketSize = 0, string clientId = "c1")
    {
        byte[] properties = maxPacketSize == 0
            ? [0x11, (byte)(expiry >> 24), (byte)(expiry >> 16), (byte)(expiry >> 8), (byte)expiry]
            :
            [
                0x11, (byte)(expiry >> 24), (byte)(expiry >> 16), (byte)(expiry >> 8), (byte)expiry,
                0x27, (byte)(maxPacketSize >> 24), (byte)(maxPacketSize >> 16), (byte)(maxPacketSize >> 8),
                (byte)maxPacketSize,
            ];
        return ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00, properties: properties,
            payload: ServerPackets.Field(System.Text.Encoding.ASCII.GetBytes(clientId)));
    }

    /// <summary>
    /// Connects a client, <c>c1</c> by default, with a session and takes its CONNACK, which says Session Present 0.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <param name="expiry">
    /// The Session Expiry Interval, in seconds.
    /// </param>
    /// <param name="clientId">
    /// The client id, ASCII.
    /// </param>
    /// <returns>
    /// The connection.
    /// </returns>
    private static TestConnection ConnectWithSession(ServerHarness harness, bool cleanStart, uint expiry = 60,
        string clientId = "c1")
    {
        TestConnection connection = harness.Accept();
        connection.Deliver(ConnectFor(cleanStart, expiry, clientId: clientId));
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        return connection;
    }

    /// <summary>
    /// Gives a task that completes with the reason of the host's <c>OnClosed</c> for a connection.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <returns>
    /// The task.
    /// </returns>
    private static Task<MqttCloseReason> WhenClosed(ServerHarness harness, MqttWireConnection connection)
    {
        TaskCompletionSource<MqttCloseReason> closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (ended, reason) =>
        {
            if (ReferenceEquals(ended, connection))
            {
                closed.TrySetResult(reason);
            }
        };
        return closed.Task;
    }
}
