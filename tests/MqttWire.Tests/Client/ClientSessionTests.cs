using MqttWire.Client;
using MqttWire.Codec;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests of the client's session (the design of sessions, 5): it asks for a session with Clean Start 1 the first time
/// and 0 after, keeps what is in flight, sends it again with DUP after a CONNACK with Session Present 1, forgets it
/// after one with Session Present 0, and is held by one client at a time.
/// </summary>
public sealed class ClientSessionTests
{
    /// <summary>
    /// A QoS 1 PUBLISH to <c>a/b</c> of <c>hi</c> with packet identifier 1, sent again: DUP 1.
    /// </summary>
    private static readonly byte[] s_publishQoS1Dup = Hex.Parse("3A 0A 00 03 61 2F 62 00 01 00 68 69");

    /// <summary>
    /// The PUBREL of packet identifier 2.
    /// </summary>
    private static readonly byte[] s_pubRel2 = Hex.Parse("62 02 00 02");

    /// <summary>
    /// The payload the tests publish.
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Proves that the constructor refuses an interval that is not more than zero, not whole seconds, or over
    /// 4,294,967,295 seconds.
    /// </summary>
    /// <param name="ticks">
    /// The interval, in ticks.
    /// </param>
    [Theory]
    [InlineData(0L)]
    [InlineData(-10_000_000L)]
    [InlineData(15_000_000L)]
    [InlineData((uint.MaxValue + 1L) * 10_000_000L)]
    public void Constructor_InvalidInterval_Throws(long ticks)
    {
        // Arrange
        TimeSpan interval = TimeSpan.FromTicks(ticks);

        // Act
        Action create = () => _ = new MqttClientSession(interval);

        // Assert
        create.ShouldThrow<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// Proves that a client with a new session connects with Clean Start 1 and the session's interval.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_NewSession_AsksCleanStart1WithTheInterval()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness harness = ClientHarness.Create(session: session);

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(ClientPackets.ConnAckAccepted);

        // Assert
        ConnectPacket connect = DecodeConnect(harness.NextPacket());
        connect.CleanStart.ShouldBeTrue();
        connect.Properties.TryGetInteger(PropertyId.SessionExpiryInterval, out uint expiry).ShouldBeTrue();
        expiry.ShouldBe(300u);
        ack.IsConnected.ShouldBeTrue();
        ack.SessionPresent.ShouldBeFalse();
        session.GrantedExpiryInterval.ShouldBe(TimeSpan.FromMinutes(5));
    }

    /// <summary>
    /// Proves that a client connects with Clean Start 0 once its session has connected before.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionUsedBefore_AsksCleanStart0()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        await LoseConnectionAsync(await ConnectedAsync(session));
        ClientHarness second = ClientHarness.Create(session: session);

        // Act
        MqttConnectAck ack = await second.ConnectAsync(ClientPackets.ConnAckSessionPresent);

        // Assert
        DecodeConnect(second.NextPacket()).CleanStart.ShouldBeFalse();
        ack.IsConnected.ShouldBeTrue();
        ack.SessionPresent.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a CONNACK with Session Present 1 that the link holds before the client encodes its CONNECT
    /// resumes the session: the read loop reads it at once, and whether the client asks to resume is decided before.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1HeldBeforeTheConnect_ResumesTheSession()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        await LoseConnectionAsync(await ConnectedAsync(session));
        ClientHarness second = ClientHarness.Create(session: session);
        second.Connector.Opening = static link => link.Deliver(ClientPackets.ConnAckSessionPresent);

        // Act
        MqttConnectAck ack = await second.Client.ConnectAsync().Within("The resumed connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.SessionPresent.ShouldBeTrue();
        DecodeConnect(second.NextPacket()).CleanStart.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that after a CONNACK with Session Present 1 the client sends the PUBREL of a publish past its PUBREC
    /// first, then the publish that had no PUBACK again with DUP 1 and its identifier, and that a new publish takes an
    /// identifier not in use.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1_SendsPubRelThenPublishesWithDup()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        first.Link.Deliver(Hex.Parse("50 02 00 02"));
        await LoseConnectionAsync(first);
        ClientHarness second = ClientHarness.Create(session: session);

        // Act
        await second.ConnectAsync(ClientPackets.ConnAckSessionPresent);
        _ = second.NextPacket();
        byte[] pubRel = second.NextPacket();
        byte[] publish = second.NextPacket();
        _ = second.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        byte[] next = second.NextPacket();

        // Assert
        pubRel.ShouldBe(s_pubRel2);
        publish.ShouldBe(s_publishQoS1Dup);
        next.ShouldBe(Hex.Parse("32 0A 00 03 61 2F 62 00 03 00 68 69"));
        session.KeptCount.ShouldBe(3);
    }

    /// <summary>
    /// Proves that the acknowledgements of what was sent again end their exchanges, and the session keeps nothing
    /// more.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Acknowledgement_OfWhatWasSentAgain_FreesTheSession()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.ExactlyOnce);
        first.Link.Deliver(Hex.Parse("50 02 00 02"));
        await LoseConnectionAsync(first);
        CountingPool pool = new();
        ClientHarness second = ClientHarness.Create(pool: pool, session: session);
        await second.ConnectAsync(ClientPackets.ConnAckSessionPresent);

        // Act
        second.Link.Deliver(ClientPackets.PubAck1);
        second.Link.Deliver(Hex.Parse("70 02 00 02"));
        int kept = session.KeptCount;
        await LoseConnectionAsync(second);

        // Assert
        kept.ShouldBe(0);
        session.KeptCount.ShouldBe(0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a CONNACK with Session Present 0 clears the session: nothing is sent again, and the next connect
    /// after it asks Clean Start 0 with nothing kept.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent0_ForgetsWhatWasKept()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        await LoseConnectionAsync(first);
        ClientHarness second = ClientHarness.Create(session: session);

        // Act
        await second.ConnectAsync(ClientPackets.ConnAckAccepted);
        _ = second.NextPacket();
        _ = second.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);

        // Assert
        second.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
        session.KeptCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a QoS 2 message received before the connection was lost, without its PUBREL, is not handed to the
    /// application again when the server sends it again on the resumed connection.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Receive_QoS2SentAgainAfterResumption_IsNotHandedOverTwice()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        int messages = 0;
        ClientHarness first = ClientHarness.Create(
            onMessage: (in MqttPublish _) => Interlocked.Increment(ref messages), session: session);
        await first.ConnectAsync(ClientPackets.ConnAckAccepted);
        first.Link.Deliver(ClientPackets.PublishQoS2Id7);
        await LoseConnectionAsync(first);
        ClientHarness second = ClientHarness.Create(
            onMessage: (in MqttPublish _) => Interlocked.Increment(ref messages), session: session);
        await second.ConnectAsync(ClientPackets.ConnAckSessionPresent);
        _ = second.NextPacket();

        // Act
        second.Link.Deliver(ClientPackets.PublishQoS2Id7Dup);
        byte[] pubRec = second.NextPacket();

        // Assert
        pubRec.ShouldBe(ClientPackets.PubRec7);
        messages.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a session is held by one client at a time: a second client's <c>ConnectAsync</c> throws while the
    /// first is connected, and nothing changes.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionHeldByAConnectedClient_Throws()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        ClientHarness second = ClientHarness.Create(session: session);

        // Act
        Func<Task> connect = () => second.Client.ConnectAsync();

        // Assert
        await connect.ShouldThrowAsync<InvalidOperationException>();
        first.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a client without a session asks for none: Clean Start 1 and no Session Expiry Interval.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_NoSession_AsksForNone()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create();

        // Act
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);

        // Assert
        ConnectPacket connect = DecodeConnect(harness.NextPacket());
        connect.CleanStart.ShouldBeTrue();
        connect.Properties.TryGetInteger(PropertyId.SessionExpiryInterval, out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that kept publishes past the server's new Receive Maximum are not dropped: the window's one place takes
    /// the first, and the second is sent again, with DUP 1, only once the first's PUBACK has freed the place.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1PastTheNewReceiveMaximum_SendsTheRestAsPlacesFree()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        await LoseConnectionAsync(first);
        CountingPool pool = new();
        ClientHarness second = ClientHarness.Create(pool: pool, session: session);
        await second.ConnectAsync(Hex.Parse("20 06 01 00 03 21 00 01"));
        _ = second.NextPacket();
        byte[] sentFirst = second.NextPacket();
        int writes = second.Link.WriteCount;

        // Act
        second.Link.Deliver(ClientPackets.PubAck1);
        await second.Link.WhenWrittenAsync(writes + 1).Within("The held publish");
        byte[] sentSecond = second.NextPacket();
        await LoseConnectionAsync(second);

        // Assert
        sentFirst.ShouldBe(s_publishQoS1Dup);
        sentSecond.ShouldBe(Hex.Parse("3A 0A 00 03 61 2F 62 00 02 00 68 69"));
        session.KeptCount.ShouldBe(1);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a resumption copies and hands over its publishes only within the bytes a stalled link may hold:
    /// with the link's writes held, 16 of 32 kept 64 KiB publishes are copied and counted among the bytes waiting to
    /// be written, a new publish is refused meanwhile, and the other 16 follow once the writes end.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1WithWritesHeld_SendsAgainWithinThePendingBytes()
    {
        // Arrange
        const int PacketSize = 65_536;
        byte[] payload = new byte[PacketSize - 12];
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        for (int i = 0; i < 32; i++)
        {
            _ = first.Client.PublishAsync("a/b", payload, MqttQoS.AtLeastOnce);
        }

        await LoseConnectionAsync(first);
        CountingPool pool = new();
        ClientHarness second = ClientHarness.Create(pool: pool, session: session);
        Task<MqttConnectAck> connect = second.Client.ConnectAsync();
        second.Link.HoldWrites();

        // Act
        second.Link.Deliver(ClientPackets.ConnAckSessionPresent);
        await connect.Within("The resumed connect");
        long pendingWhileHeld = second.Client.PendingPublishBytes;
        long peakWhileHeld = pool.PeakBytesOutstanding;
        MqttRequestResult refused = await second.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
        int written = second.Link.WriteCount;
        second.Link.CompleteHeldWrites();
        await second.Link.WhenWrittenAsync(written + 32);

        // Assert
        pendingWhileHeld.ShouldBe(ClientLimits.MaxPendingPublishBytes);
        // Besides the copies, the client holds its small buffers: the read loop's receive buffer, a few KiB.
        peakWhileHeld.ShouldBeLessThanOrEqualTo(ClientLimits.MaxPendingPublishBytes + 16_384);
        refused.Status.ShouldBe(MqttRequestStatus.SendQueueFull);
        session.KeptCount.ShouldBe(32);

        // Also while the rest went out: each copy is made once the buffer of the write that ended is back.
        pool.PeakBytesOutstanding.ShouldBeLessThanOrEqualTo(ClientLimits.MaxPendingPublishBytes + 16_384);
        await LoseConnectionAsync(second);

        // Read once the send path has ended: a write's bytes are given back after its buffer.
        second.Client.PendingPublishBytes.ShouldBe(0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a kept publish larger than the server's new Maximum Packet Size is not sent again, but dropped
    /// from the session (MQTT 5, 3.2.2.3.6), and that its copy goes back to the pool.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1KeptPublishPastTheNewMaximumPacketSize_DropsIt()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        _ = first.Client.PublishAsync("a/b", s_hi, MqttQoS.AtLeastOnce);
        await LoseConnectionAsync(first);
        CountingPool pool = new();
        ClientHarness second = ClientHarness.Create(pool: pool, session: session);

        // Act
        await second.ConnectAsync(Hex.Parse("20 08 01 00 05 27 00 00 00 0B"));
        _ = second.NextPacket();
        _ = second.Client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);

        // Assert
        second.NextPacket().ShouldBe(ClientPackets.PublishQoS0);
        session.KeptCount.ShouldBe(0);
        await LoseConnectionAsync(second);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client that no longer holds the session cannot change it: what it keeps or forgets after it
    /// released the session to another client is ignored.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Keep_ByAClientThatReleasedTheSession_ChangesNothing()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        await using MqttWireClient finished = ClientHarness.Create().Client;
        await using MqttWireClient successor = ClientHarness.Create().Client;
        session.TryAcquire(finished).ShouldBeTrue();
        session.Release(finished);
        session.TryAcquire(successor).ShouldBeTrue();
        session.Keep(successor, 1, s_publishQoS1Dup).ShouldBeTrue();

        // Act
        bool kept = session.Keep(finished, 2, s_publishQoS1Dup);
        bool forgotten = session.Forget(finished, 1);

        // Assert
        kept.ShouldBeFalse();
        forgotten.ShouldBeFalse();
        session.KeptCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that the room a publish's write gives back counts only once its buffer is back in the pool: a PUBACK
    /// that comes while the buffer is being returned frees a place in the Receive Maximum, and the next kept publish
    /// is still copied only after the return, so that the copies stay within the pending bytes.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_SessionPresent1AcknowledgedAsAWriteEnds_CopiesAgainOnlyOnceTheBufferIsBack()
    {
        // Arrange
        const int PacketSize = 65_536;
        byte[] payload = new byte[PacketSize - 12];
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = await ConnectedAsync(session);
        for (int i = 0; i < 32; i++)
        {
            _ = first.Client.PublishAsync("a/b", payload, MqttQoS.AtLeastOnce);
        }

        await LoseConnectionAsync(first);
        CountingPool pool = new();
        using ManualResetEventSlim handled = new();
        ClientHarness second = ClientHarness.Create(
            pool: pool,
            onMessage: (in MqttPublish _) => handled.Set(),
            session: session);
        Task<MqttConnectAck> connect = second.Client.ConnectAsync();
        second.Link.HoldWrites();
        second.Link.Deliver(ClientPackets.ConnAckSessionPresent);
        await connect.Within("The resumed connect");
        int written = second.Link.WriteCount;
        int armed = 1;
        bool handledInTime = true;

        // The first publish's buffer is on its way back to the pool: its PUBACK comes now, and the message behind it
        // tells that the read loop has handled the PUBACK.
        pool.Returning = array =>
        {
            if (array.Length >= PacketSize && Interlocked.Exchange(ref armed, 0) == 1)
            {
                second.Link.Deliver([.. ClientPackets.PubAck1, .. ClientPackets.PublishQoS0]);
                handledInTime = handled.Wait(TimeSpan.FromSeconds(30));
            }
        };

        // Act
        second.Link.CompleteHeldWrites();
        await second.Link.WhenWrittenAsync(written + 32);

        // Assert
        handledInTime.ShouldBeTrue();
        Volatile.Read(ref armed).ShouldBe(0);

        // Besides the copies, the client holds its small buffers: the read loop's receive buffer, a few KiB.
        pool.PeakBytesOutstanding.ShouldBeLessThanOrEqualTo(ClientLimits.MaxPendingPublishBytes + 16_384);
        session.KeptCount.ShouldBe(31);
        await LoseConnectionAsync(second);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a <c>TryPublish</c> the send path refused, because the connection's end began while the call ran,
    /// is either forgotten by the session and reported as not sent, while its client still holds the session, or,
    /// once the connection has ended and given the session up with the publish in it, reported as taken: the
    /// session never sends a publish its caller was told was not sent.
    /// </summary>
    /// <param name="endsFirst">
    /// Whether the connection ends, and gives the session up, before the refused publish is cleaned up.
    /// </param>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TryPublish_RefusedAsTheEndBegins_IsTakenOnlyWhenTheSessionKeepsIt(bool endsFirst)
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        CountingPool pool = new();
        using ManualResetEventSlim closed = new();
        ClientHarness harness = ClientHarness.Create(pool: pool, onClosed: _ => closed.Set(), session: session);
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        MqttWireClient client = harness.Client;
        int testThread = Environment.CurrentManagedThreadId;
        ValueTask dispose = default;
        int armed = 0;
        bool endedInTime = true;

        // The publish rents its buffer after its check against the connection: a dispose that begins then makes the
        // send path refuse it, after the session has kept its copy.
        pool.Renting = _ =>
        {
            pool.Renting = null;
            dispose = client.DisposeAsync();
            Volatile.Write(ref armed, 1);
        };

        // The refused publish's give-back, on this thread, comes before its clean-up: the connection ends here.
        pool.Returning = _ =>
        {
            if (endsFirst
                && Environment.CurrentManagedThreadId == testThread
                && Interlocked.Exchange(ref armed, 0) == 1)
            {
                harness.Link.EndFromPeer();
                endedInTime = closed.Wait(TimeSpan.FromSeconds(30));
            }
        };

        // Act
        bool taken = client.TryPublish("a/b", s_hi, MqttQoS.AtLeastOnce, out MqttRequestStatus failure);
        harness.Link.EndFromPeer();
        await dispose.AsTask().Within("The dispose");

        // Assert
        endedInTime.ShouldBeTrue();
        taken.ShouldBe(endsFirst);
        failure.ShouldBe(endsFirst ? MqttRequestStatus.Completed : MqttRequestStatus.NotConnected);
        session.KeptCount.ShouldBe(endsFirst ? 1 : 0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Connects a client with a session, and takes its CONNECT.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <returns>
    /// The connected client's harness.
    /// </returns>
    private static async Task<ClientHarness> ConnectedAsync(MqttClientSession session)
    {
        ClientHarness harness = ClientHarness.Create(session: session);
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        _ = harness.NextPacket();
        return harness;
    }

    /// <summary>
    /// Ends a client's link from the server's side and waits until the client has reported the end, by which time
    /// its session is free.
    /// </summary>
    /// <param name="harness">
    /// The client's harness.
    /// </param>
    /// <returns>
    /// A task that completes once the client has closed.
    /// </returns>
    private static async Task LoseConnectionAsync(ClientHarness harness)
    {
        harness.Link.EndFromPeer();
        await harness.Client.DisposeAsync().AsTask().Within("The client's end");
    }

    /// <summary>
    /// Decodes a CONNECT the client wrote.
    /// </summary>
    /// <param name="packet">
    /// The packet.
    /// </param>
    /// <returns>
    /// The decoded CONNECT.
    /// </returns>
    private static ConnectPacket DecodeConnect(byte[] packet)
    {
        ConnectCodec.TryDecode(packet, out ConnectPacket connect).ShouldBe(MqttReasonCode.Success);
        return connect;
    }
}
