using System.Buffers;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <c>mqttwire.server.queue.length</c> and <c>mqttwire.server.queue.size</c> (the design of metrics, 5.2 and
/// 6.4): what waits in the outgoing queues of the Active connections, summed by the sweep and reported by a
/// collection.
/// </summary>
public sealed class QueueMetricsTests
{
    /// <summary>
    /// The name of the instrument of the messages that wait.
    /// </summary>
    private const string Length = "mqttwire.server.queue.length";

    /// <summary>
    /// The name of the instrument of the bytes that wait.
    /// </summary>
    private const string Size = "mqttwire.server.queue.size";

    /// <summary>
    /// Proves that the instruments report nothing, not 0, before a sweep has measured.
    /// </summary>
    [Fact]
    public void Queues_BeforeTheFirstSweep_ReportNothing()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        harness.Connect();

        // Act
        List<Measured> collected = capture.Collect();

        // Assert
        collected.ShouldNotContain(static m => m.Instrument == Length || m.Instrument == Size);
    }

    /// <summary>
    /// Proves that a sweep reports the sums over the connections of the messages and the bytes that wait behind a
    /// held write, without a tag, and 0 and 0 once the writes are released and it has swept again.
    /// </summary>
    [Fact]
    public void Queues_BehindHeldWrites_AreTheSumsOverTheConnections()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection first = harness.Connect("c1");
        TestConnection second = harness.Connect("c2");
        first.Link.HoldWrites();
        second.Link.HoldWrites();
        SendQoS0(first.Connection.ShouldNotBeNull(), count: 3);
        SendQoS0(second.Connection.ShouldNotBeNull(), count: 5);
        long queuedBytes = (long)first.Connection.ShouldNotBeNull().QueuedBytesNow
            + second.Connection.ShouldNotBeNull().QueuedBytesNow;

        // Act
        Sweep(harness);
        (double, double) held = Queues(capture);
        first.CompleteHeldWrites();
        second.CompleteHeldWrites();
        Sweep(harness);
        (double, double) released = Queues(capture);

        // Assert
        queuedBytes.ShouldBeGreaterThan(0);
        held.ShouldBe((6, queuedBytes));
        released.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that deliveries at QoS 1 that wait for room in the client's window count: with a Receive Maximum of 1,
    /// two of three wait.
    /// </summary>
    [Fact]
    public void Queues_BehindAFullWindow_Count()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect(connect: ServerPackets.BuildConnect(flags: 0x02,
            properties: [0x21, 0x00, 0x01], payload: ServerPackets.Field("c1"u8)));
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        for (int message = 0; message < 3; message++)
        {
            server.TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtLeastOnce)
                .ShouldBe(MqttSendResult.Taken);
        }

        // Act
        Sweep(harness);
        (double Messages, double Bytes) queues = Queues(capture);

        // Assert
        queues.Messages.ShouldBe(2);
        queues.Bytes.ShouldBe(server.QueuedBytesNow);
        queues.Bytes.ShouldBeGreaterThan(0);
    }

    /// <summary>
    /// Proves that what a session keeps while its client is away is in neither instrument.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Queues_OfAnAwaySession_AreNotCounted()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect(connect: ConnectWithSession());
        connection.Link.HoldWrites();
        SendQoS1(connection.Connection.ShouldNotBeNull(), count: 3);
        Sweep(harness);
        (double, double) whileConnected = Queues(capture);

        // Act
        connection.Link.EndFromPeer();
        connection.CompleteHeldWrites();
        await connection.RunEnded();
        Sweep(harness);
        (double, double) whileAway = Queues(capture);

        // Assert
        whileConnected.Item1.ShouldBe(2);
        harness.Server.Registry.AwayNow.ShouldBe(1);
        whileAway.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that a connection that a sweep closes for its keep-alive is out of the sums the sweeps report from then
    /// on, though its held write still keeps it in its slot and its session keeps its queue until its run ends, and
    /// that it was counted before.
    /// </summary>
    [Fact]
    public void Queues_ClosedConnection_LeavesThem()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect(connect: ConnectWithSession());
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();
        SendQoS1(server, count: 4);
        Sweep(harness);
        (double, double) whileOpen = Queues(capture);

        // Act: past one and a half times the keep-alive of 30 seconds, so that a sweep closes the connection.
        harness.Time.Advance(TimeSpan.FromSeconds(46));
        (double, double) afterTheClose = Queues(capture);

        // Assert
        whileOpen.Item1.ShouldBe(3);
        server.StateNow.ShouldNotBe(ConnectionState.Active);
        server.WaitingMessagesNow.ShouldBe(3);
        harness.Server.Registry.Slots.ShouldContain(slot => ReferenceEquals(slot, server));
        afterTheClose.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that a sweep that finds no listener throws the last sums away: a listener that comes afterwards is
    /// given nothing, not 0 and not the old sums, until the next sweep has measured.
    /// </summary>
    [Fact]
    public void Queues_AfterATimeWithoutAListener_ReportNothingUntilTheNextSweep()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        TestConnection connection = harness.Connect();
        connection.Link.HoldWrites();
        SendQoS0(connection.Connection.ShouldNotBeNull(), count: 3);
        (double, double) measured;
        using (MeterCapture first = new(meters))
        {
            Sweep(harness);
            measured = Queues(first);
        }

        // Act: the first listener has stopped.
        Sweep(harness);
        using MeterCapture second = new(meters);
        List<Measured> beforeTheNextSweep = second.Collect();
        Sweep(harness);
        (double, double) afterTheNextSweep = Queues(second);

        // Assert
        measured.Item1.ShouldBe(2);
        beforeTheNextSweep.ShouldNotContain(static m => m.Instrument == Length || m.Instrument == Size);
        afterTheNextSweep.ShouldBe(measured);
    }

    /// <summary>
    /// Proves that a sweep that began before the one reported last changes nothing when it finishes: neither its sums
    /// nor that it found no listener.
    /// </summary>
    [Fact]
    public void PublishQueues_FromAnOlderSweep_ChangesNothing()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness published = ServerHarness.Create(meters: meters);
        using TestMeterFactory otherMeters = new();
        ServerHarness forgotten = ServerHarness.Create(meters: otherMeters);
        using MeterCapture publishedCapture = new(meters);
        using MeterCapture forgottenCapture = new(otherMeters);
        ServerMetrics publishing = published.Server.Metrics.ShouldNotBeNull();
        ServerMetrics forgetting = forgotten.Server.Metrics.ShouldNotBeNull();
        (long, long) publishingSweeps = (publishing.BeginSweep(), publishing.BeginSweep());
        (long, long) forgettingSweeps = (forgetting.BeginSweep(), forgetting.BeginSweep());

        // Act
        publishing.PublishQueues(2, messages: 3, bytes: 300);
        publishing.PublishQueues(1, messages: 9, bytes: 900);
        publishing.ForgetQueues(1);
        forgetting.ForgetQueues(2);
        forgetting.PublishQueues(1, messages: 9, bytes: 900);

        // Assert
        publishingSweeps.ShouldBe((1, 2));
        forgettingSweeps.ShouldBe((1, 2));
        Queues(publishedCapture).ShouldBe((3, 300));
        forgottenCapture.Collect().ShouldNotContain(static m => m.Instrument == Length || m.Instrument == Size);
    }

    /// <summary>
    /// Proves that a size above what an <see cref="int"/> holds is reported exactly.
    /// </summary>
    [Fact]
    public void PublishQueues_OverTwoGibibytes_IsExact()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        ServerMetrics metrics = harness.Server.Metrics.ShouldNotBeNull();

        // Act
        metrics.PublishQueues(metrics.BeginSweep(), messages: 1, bytes: 3_000_000_000);

        // Assert
        Queues(capture).ShouldBe((1, 3_000_000_000));
    }

    /// <summary>
    /// Proves that after the server has stopped the instruments report 0 and 0, whatever a sweep that began before or
    /// after the stop publishes or forgets.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Queues_AfterTheStop_AreZeroWhateverASweepPublishes()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        ServerMetrics metrics = harness.Server.Metrics.ShouldNotBeNull();
        metrics.PublishQueues(metrics.BeginSweep(), messages: 5, bytes: 500);
        long running = metrics.BeginSweep();
        (double, double) beforeTheStop = Queues(capture);

        // Act
        await harness.Server.StopAsync().Within("The server's stop");
        (double, double) atTheStop = Queues(capture);
        metrics.PublishQueues(running, messages: 9, bytes: 900);
        (double, double) afterTheRunningSweep = Queues(capture);
        metrics.PublishQueues(metrics.BeginSweep(), messages: 7, bytes: 700);
        harness.Server.Sweep();
        metrics.ForgetQueues(metrics.BeginSweep());
        (double, double) afterTheStop = Queues(capture);

        // Assert
        beforeTheStop.ShouldBe((5, 500));
        atTheStop.ShouldBe((0, 0));
        afterTheRunningSweep.ShouldBe((0, 0));
        afterTheStop.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that a server stopped before it was started reports 0 and 0 for its queues, and that collecting does
    /// not throw.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Queues_StoppedBeforeTheStart_AreZero()
    {
        // Arrange
        using TestMeterFactory meters = new();
        MqttWireServer server = new(new RecordingHandler(), new MqttWireServerOptions(), new RecordingLogger(),
            TimeProvider.System, ArrayPool<byte>.Shared, pools: null, meters);
        using MeterCapture capture = new(meters);

        // Act
        await server.StopAsync().Within("The server's stop");
        (double, double) queues = Queues(capture);

        // Assert
        queues.ShouldBe((0, 0));
    }

    /// <summary>
    /// Runs one sweep of the server, as its timer would.
    /// </summary>
    /// <param name="harness">
    /// The harness of the server.
    /// </param>
    private static void Sweep(ServerHarness harness) =>
        harness.Timers.PeriodicTimers().ShouldHaveSingleItem().Fire();

    /// <summary>
    /// Collects once and gives the values of the two instruments, after checking that each gave exactly one
    /// measurement, without a tag.
    /// </summary>
    /// <param name="capture">
    /// The capture to collect with.
    /// </param>
    /// <returns>
    /// The messages and the bytes that wait.
    /// </returns>
    private static (double Messages, double Bytes) Queues(MeterCapture capture)
    {
        List<Measured> collected = capture.Collect();
        Measured length = collected.Where(static m => m.Instrument == Length).ShouldHaveSingleItem();
        Measured size = collected.Where(static m => m.Instrument == Size).ShouldHaveSingleItem();
        length.Tags.ShouldBeEmpty();
        size.Tags.ShouldBeEmpty();
        return (length.Value, size.Value);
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
    /// Sends messages at QoS 1 to topic <c>a/b</c>, each taken.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="count">
    /// How many.
    /// </param>
    private static void SendQoS1(MqttWireConnection server, int count)
    {
        for (int message = 0; message < count; message++)
        {
            server.TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtLeastOnce)
                .ShouldBe(MqttSendResult.Taken);
        }
    }

    /// <summary>
    /// Builds the CONNECT of client <c>c1</c> with a clean start and a Session Expiry Interval of 60 seconds.
    /// </summary>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectWithSession() =>
        ServerPackets.BuildConnect(flags: 0x02, properties: [0x11, 0x00, 0x00, 0x00, 0x3C],
            payload: ServerPackets.Field("c1"u8));
}
