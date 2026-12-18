using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <c>mqttwire.server.messages</c> and <c>mqttwire.server.network.io</c> (the design of metrics, 5.2 and
/// 6.3): the PUBLISH packets and the bytes of MQTT a server receives and sends, read by a collection, by
/// <c>network.io.direction</c>.
/// </summary>
public sealed class TrafficMetricsTests
{
    /// <summary>
    /// The name of the instrument of the messages.
    /// </summary>
    private const string Messages = "mqttwire.server.messages";

    /// <summary>
    /// The name of the instrument of the bytes.
    /// </summary>
    private const string Bytes = "mqttwire.server.network.io";

    /// <summary>
    /// The key of the tag of the direction.
    /// </summary>
    private const string Direction = "network.io.direction";

    /// <summary>
    /// The payload limit of the tests of the received messages, which puts the end of the skip band at 16 KiB.
    /// </summary>
    private const int Limit = 1_024;

    /// <summary>
    /// The largest Remaining Length of a PUBLISH that is skipped rather than ending the connection, with
    /// <see cref="Limit"/>.
    /// </summary>
    private const int SkipBandEnd = 16 * Limit;

    /// <summary>
    /// Proves that the bytes of a whole connection are those of the link: what was delivered is received, and what
    /// the link took is transmitted, every packet included.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Bytes_OfAWholeConnection_AreThoseOfTheLink()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Accept();
        byte[] connect = ServerPackets.ConnectFor("c1");
        long delivered = 0;
        long written = 0;

        // Act
        connection.Deliver(connect);
        delivered += connect.Length;
        written += connection.TakeWritten().Length;
        connection.Deliver(ClientPackets.PublishQoS1);
        delivered += ClientPackets.PublishQoS1.Length;
        connection.Connection.ShouldNotBeNull()
            .TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        connection.Deliver(ClientPackets.PubAck1);
        delivered += ClientPackets.PubAck1.Length;
        connection.Deliver(ClientPackets.PingReq);
        delivered += ClientPackets.PingReq.Length;
        connection.Deliver(ClientPackets.Disconnect);
        delivered += ClientPackets.Disconnect.Length;
        await connection.RunEnded();
        written += connection.TakeWritten().Length;

        // Assert
        written.ShouldBe(ServerPackets.ConnAck.Length + ClientPackets.PubAck1.Length
            + ServerPackets.Delivery(MqttQoS.AtLeastOnce, 1, "hi"u8).Length + ClientPackets.PingResp.Length);
        Traffic(capture, Bytes).ShouldBe((delivered, written));
        Traffic(capture, Messages).ShouldBe((1, 1));
    }

    /// <summary>
    /// Proves that the bytes of a connection the host refuses are counted: its CONNECT received, its CONNACK sent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Bytes_OfARefusedConnect_AreCounted()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        harness.Handler.Connect = static (_, _) =>
            ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized));
        TestConnection connection = harness.Accept();

        // Act
        connection.Deliver(ServerPackets.Connect);
        await connection.RunEnded();

        // Assert
        byte[] written = connection.TakeWritten();
        written.ShouldBe(ServerPackets.ConnAckRefused(MqttReasonCode.NotAuthorized));
        Traffic(capture, Bytes).ShouldBe((ServerPackets.Connect.Length, written.Length));
    }

    /// <summary>
    /// Proves that an answer to a challenge that comes after the exchange ran out of time, and ends the read that
    /// waited for it, is thrown away and not counted: only the CONNECT is received.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Bytes_OfALateAnswerToAChallenge_AreNotCounted()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(static options => options.EnhancedAuthentication = true,
            meters: meters);
        using MeterCapture capture = new(meters);
        harness.Handler.Connect = static (_, _) =>
            ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        // The wait for the answer completes at once, so that what waits for the client is the read itself.
        connection.Link.SkipWaits();
        byte[] connect = ServerPackets.BuildConnect(flags: 0x02, properties: [0x15, .. ServerPackets.Field("m"u8)],
            payload: ServerPackets.Field("c1"u8));
        connection.DeliverInline(connect);
        byte[] challenge = connection.TakeWritten();

        // Act
        harness.Advance(ServerLimits.AuthenticationDeadline);
        await connection.Link.WhenWrittenAsync(2);
        connection.Link.Deliver(KnownPackets.AuthContinue);
        await connection.RunEnded();

        // Assert
        byte[] refusal = connection.TakeWritten();
        refusal.ShouldBe(ServerPackets.ConnAckRefused(MqttReasonCode.ProtocolError));
        Traffic(capture, Bytes).ShouldBe((connect.Length, challenge.Length + refusal.Length));
    }

    /// <summary>
    /// Proves that every PUBLISH that was decoded or skipped is counted once as received, at every QoS: one message,
    /// a repetition (of a remembered identifier at QoS 2), one the host refuses, one skipped for its size, one that
    /// ends the connection on its fixed header alone (not counted), and one that came behind the CONNECT in one read.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the PUBLISH packets.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce)]
    [InlineData(MqttQoS.AtLeastOnce)]
    [InlineData(MqttQoS.ExactlyOnce)]
    public async Task Messages_Received_CountEveryOneDecodedOrSkipped(MqttQoS qos)
    {
        // Arrange
        string[] scenarios = ["one", "repeated", "refused", "skipped", "endedByItsHeader", "behindTheConnect"];
        List<double> received = [];

        // Act
        foreach (string scenario in scenarios)
        {
            received.Add(await ReceivedMessagesAsync(scenario, qos));
        }

        // Assert
        received.ShouldBe([1, 2, 1, 1, 0, 1]);
    }

    /// <summary>
    /// Proves that a message written in pieces counts once as sent, while its bytes are those the link took.
    /// </summary>
    [Fact]
    public void Messages_Sent_CountOnceWhateverTheirPieces()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect();
        List<ReadOnlyMemory<byte>> writes = [];
        connection.Link.Writing = writes.Add;

        // Act
        MqttSendResult result = connection.Connection.ShouldNotBeNull()
            .TrySend(ServerHarness.Topic, new byte[200_000], MqttQoS.AtMostOnce);
        byte[] written = connection.TakeWritten();

        // Assert
        result.ShouldBe(MqttSendResult.Taken);
        writes.Count.ShouldBeGreaterThan(1);
        Traffic(capture, Messages).ShouldBe((0, 1));
        Traffic(capture, Bytes).ShouldBe((ServerPackets.ConnectFor("c1").Length,
            ServerPackets.ConnAck.Length + written.Length));
    }

    /// <summary>
    /// Proves that messages that wait behind a held write count as sent when their turn comes, not when they are
    /// taken.
    /// </summary>
    [Fact]
    public void Messages_Sent_WaitingOnes_CountWhenTheirTurnComes()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect();
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();
        SendQoS0(server, count: 4);

        // Act
        (double, double) whileHeld = Traffic(capture, Messages);
        connection.CompleteHeldWrites();
        (double, double) released = Traffic(capture, Messages);

        // Assert
        whileHeld.ShouldBe((0, 1));
        released.ShouldBe((0, 4));
    }

    /// <summary>
    /// Proves that a message whose lifetime passes while it waits, and one dropped while it waits because its
    /// connection closes, never count as sent.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Messages_Sent_ExpiredOrDroppedWhileWaiting_AreNot()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect();
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();
        server.TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtMostOnce);
        server.TrySend(ServerHarness.Topic, "m2"u8.ToArray(), MqttQoS.AtMostOnce, retain: false,
            TimeSpan.FromSeconds(5));

        // Act
        harness.Time.Advance(TimeSpan.FromSeconds(5));
        connection.CompleteHeldWrites();
        (double, double) afterTheExpiry = Traffic(capture, Messages);
        connection.Link.HoldWrites();
        server.TrySend(ServerHarness.Topic, "m3"u8.ToArray(), MqttQoS.AtMostOnce);
        server.TrySend(ServerHarness.Topic, "m4"u8.ToArray(), MqttQoS.AtMostOnce);
        connection.Link.EndFromPeer();
        connection.CompleteHeldWrites();
        await connection.RunEnded();

        // Assert
        afterTheExpiry.ShouldBe((0, 1));
        connection.TakeWritten().ShouldBe([.. ServerPackets.Delivery("m1"u8), .. ServerPackets.Delivery("m3"u8)]);
        Traffic(capture, Messages).ShouldBe((0, 2));
    }

    /// <summary>
    /// Proves that a message a resumed session sends again counts again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Messages_Sent_AgainToAResumedSession_CountAgain()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection first = harness.Connect(connect: ConnectWithSession(cleanStart: true));
        first.Connection.ShouldNotBeNull()
            .TrySend(ServerHarness.Topic, "q1"u8.ToArray(), MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectWithSession(cleanStart: false));

        // Assert
        byte[] again = ServerPackets.Delivery(MqttQoS.AtLeastOnce, 1, "q1"u8);
        again[0] |= 0x08;
        second.TakeWritten().AsSpan().EndsWith(again).ShouldBeTrue();
        Traffic(capture, Messages).ShouldBe((0, 2));
    }

    /// <summary>
    /// Proves that nothing is counted while nobody listens, and that the sums go on from where they were when a
    /// listener comes back (the design of metrics, 6.3).
    /// </summary>
    [Fact]
    public void Traffic_ListenerLeavesAndAnotherComes_GoesOnFromWhereItWas()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        MeterCapture first = new(meters);
        TestConnection connection = harness.Connect();
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        SendQoS0(server, count: 2);

        // Act
        first.Dispose();
        SendQoS0(server, count: 5);
        using MeterCapture second = new(meters);
        (double, double) whenItCame = Traffic(second, Messages);
        SendQoS0(server, count: 1);
        (double, double) afterOneMore = Traffic(second, Messages);

        // Assert
        whenItCame.ShouldBe((0, 2));
        afterOneMore.ShouldBe((0, 3));
    }

    /// <summary>
    /// Runs one scenario of the received messages on a server of its own, with <see cref="Limit"/> as its payload
    /// limit, and gives the messages it counted as received.
    /// </summary>
    /// <param name="scenario">
    /// The scenario: <c>one</c>, <c>repeated</c>, <c>refused</c>, <c>skipped</c>, <c>endedByItsHeader</c> or
    /// <c>behindTheConnect</c>.
    /// </param>
    /// <param name="qos">
    /// The QoS of the PUBLISH packets.
    /// </param>
    /// <returns>
    /// The messages received.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The scenario is none of those.
    /// </exception>
    private static async Task<double> ReceivedMessagesAsync(string scenario, MqttQoS qos)
    {
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(static options => options.MaxPublishPayloadBytes = Limit,
            meters: meters);
        using MeterCapture capture = new(meters);
        byte[] publish = ServerPackets.BuildPublish(qos, "a/b"u8, packetIdentifier: 7, properties: [], "hi"u8);
        if (scenario == "behindTheConnect")
        {
            harness.Accept().Deliver([.. ServerPackets.ConnectFor("c1"), .. publish]);
            return Traffic(capture, Messages).Receive;
        }

        TestConnection connection = harness.Connect();
        switch (scenario)
        {
            case "one":
                connection.Deliver(publish);
                break;

            case "repeated":
                connection.Deliver(publish);
                connection.Deliver(publish);
                break;

            case "refused":
                harness.Handler.Publish = static (_, in _) => MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
                connection.Deliver(publish);
                break;

            case "skipped":
                connection.Deliver(ServerPackets.BuildPublishOfLength(qos, SkipBandEnd));
                break;

            case "endedByItsHeader":
                connection.Deliver(ServerPackets.BuildPublishOfLength(qos, SkipBandEnd + 1));
                await connection.RunEnded();
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(scenario), scenario, "No such scenario.");
        }

        return Traffic(capture, Messages).Receive;
    }

    /// <summary>
    /// Collects once and gives the two values of an instrument of the traffic, after checking that it gave exactly
    /// one for each direction and no other tag.
    /// </summary>
    /// <param name="capture">
    /// The capture to collect with.
    /// </param>
    /// <param name="instrument">
    /// <see cref="Messages"/> or <see cref="Bytes"/>.
    /// </param>
    /// <returns>
    /// What was received and what was sent.
    /// </returns>
    private static (double Receive, double Transmit) Traffic(MeterCapture capture, string instrument)
    {
        List<Measured> measured = [.. capture.Collect().Where(m => m.Instrument == instrument)];
        measured.Count.ShouldBe(2);
        measured.ShouldAllBe(static m => m.Tags.Count == 1);
        Measured receive = measured.Where(static m => (string?)m.Tags[Direction] == "receive").ShouldHaveSingleItem();
        Measured transmit = measured.Where(static m => (string?)m.Tags[Direction] == "transmit").ShouldHaveSingleItem();
        return (receive.Value, transmit.Value);
    }

    /// <summary>
    /// Sends messages at QoS 0 to topic <c>a/b</c>, each taken.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="count">
    /// How many.
    /// </param>
    private static void SendQoS0(MqttWireConnection server, int count)
    {
        for (int message = 0; message < count; message++)
        {
            server.TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        }
    }

    /// <summary>
    /// Builds the CONNECT of client <c>c1</c> with a Session Expiry Interval of 60 seconds.
    /// </summary>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectWithSession(bool cleanStart) =>
        ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00,
            properties: [0x11, 0x00, 0x00, 0x00, 0x3C], payload: ServerPackets.Field("c1"u8));
}
