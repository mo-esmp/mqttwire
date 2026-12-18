using System.Diagnostics.Metrics;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the server's meter (the design of metrics, 5.1 and 5.2) and of its open connections and away sessions
/// (6.1 and 6.2), read through a listener of the meter's own factory.
/// </summary>
public sealed class ServerMetricsTests
{
    /// <summary>
    /// The name of the instrument of the open connections.
    /// </summary>
    private const string Active = "mqttwire.server.connection.active";

    /// <summary>
    /// The name of the instrument of the away sessions.
    /// </summary>
    private const string Away = "mqttwire.server.session.away";

    /// <summary>
    /// Proves that connections admitted before a listener starts are counted by its first collection, without a
    /// tag, and that no session is away.
    /// </summary>
    [Fact]
    public void Collect_ConnectionsOpenBeforeTheListener_AreCounted()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        harness.Connect("c1");
        harness.Connect("c2");

        // Act
        using MeterCapture capture = new(meters);
        List<Measured> collected = capture.Collect();

        // Assert
        ValueOf(collected, Active).ShouldBe(2);
        ValueOf(collected, Away).ShouldBe(0);
    }

    /// <summary>
    /// Proves that a connection that takes the client id of an open one leaves the number of open connections as it
    /// was.
    /// </summary>
    [Fact]
    public void Collect_AfterATakeover_IsUnchanged()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        harness.Connect("c1");
        double before = ValueOf(capture.Collect(), Active);

        // Act
        harness.Connect("c1");
        double after = ValueOf(capture.Collect(), Active);

        // Assert
        before.ShouldBe(1);
        after.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a session moves from the open connections to the away sessions when its link drops, back when its
    /// client resumes it, and out of both when it expires.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Collect_SessionAcrossAReconnect_MovesBetweenActiveAndAway()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), meters: meters);
        using MeterCapture capture = new(meters);
        TaskCompletionSource expired = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (_, reason) =>
        {
            if (reason == MqttCloseReason.SessionExpired)
            {
                expired.TrySetResult();
            }
        };
        TestConnection first = harness.Accept();
        first.Deliver(ConnectWithSession(cleanStart: true));
        first.TakeWritten().ShouldBe(ServerPackets.ConnAck);

        // Act
        (double, double) connected = ActiveAndAway(capture);
        first.Link.EndFromPeer();
        await first.RunEnded();
        (double, double) dropped = ActiveAndAway(capture);
        TestConnection second = harness.Accept();
        second.Deliver(ConnectWithSession(cleanStart: false));
        byte[] resumedConnAck = second.TakeWritten();
        (double, double) resumed = ActiveAndAway(capture);
        second.Link.EndFromPeer();
        await second.RunEnded();
        (double, double) droppedAgain = ActiveAndAway(capture);
        harness.Advance(TimeSpan.FromSeconds(4));
        await expired.Task.Within("OnClosed of the expired session");
        (double, double) ended = ActiveAndAway(capture);

        // Assert
        connected.ShouldBe((1, 0));
        dropped.ShouldBe((0, 1));
        resumedConnAck[2].ShouldBe((byte)0x01, "The CONNACK's Session Present flag: the session was resumed.");
        resumed.ShouldBe((1, 0));
        droppedAgain.ShouldBe((0, 1));
        ended.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that a stopped server reports no open connection and no away session, though one session was away and
    /// one connection open when the stop began.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Collect_AfterTheStopWithASessionAway_ReportsZeroForBoth()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(
            static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1), meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection away = harness.Accept();
        away.Deliver(ConnectWithSession(cleanStart: true));
        away.Link.EndFromPeer();
        await away.RunEnded();
        harness.Connect("c2");
        (double, double) beforeTheStop = ActiveAndAway(capture);

        // Act
        await harness.StopAsync();
        (double, double) afterTheStop = ActiveAndAway(capture);

        // Assert
        beforeTheStop.ShouldBe((1, 1));
        afterTheStop.ShouldBe((0, 0));
    }

    /// <summary>
    /// Proves that a collection takes no lock the host's <c>OnAdmit</c> runs under: it returns while another thread
    /// is held inside <c>OnAdmit</c>, which is still held when it returns.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Collect_WhileOnAdmitIsHeld_Completes()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        using ManualResetEventSlim entered = new();
        using ManualResetEventSlim released = new();
        bool releasedInTime = false;
        harness.Handler.Admit = (_, _) =>
        {
            entered.Set();
            // Bounded, so that a collection that waits for this lock fails the test instead of hanging it.
            releasedInTime = released.Wait(BoundedWaits.Limit);
            return MqttAdmitResult.Accepted;
        };
        Task connecting = Task.Run(() => harness.Accept().Deliver(ServerPackets.ConnectFor("c1")));
        entered.Wait(BoundedWaits.Limit).ShouldBeTrue("The host's OnAdmit was not called.");

        // Act
        List<Measured> collected = capture.Collect();
        released.Set();
        await connecting.Within("The admission");

        // Assert
        releasedInTime.ShouldBeTrue("The collection waited for OnAdmit to give up.");
        ValueOf(collected, Active).ShouldBe(0);
    }

    /// <summary>
    /// Proves that two servers, each with a factory of its own, have a meter each, told apart by its scope: a
    /// listener of one factory sees that server's connections only.
    /// </summary>
    [Fact]
    public void Collect_TwoServers_KeepTheirNumbersApartByScope()
    {
        // Arrange
        using TestMeterFactory firstMeters = new();
        using TestMeterFactory secondMeters = new();
        ServerHarness first = ServerHarness.Create(meters: firstMeters);
        ServerHarness second = ServerHarness.Create(meters: secondMeters);
        first.Connect("c1");
        second.Connect("c1");
        second.Connect("c2");
        using MeterCapture firstCapture = new(firstMeters);
        using MeterCapture secondCapture = new(secondMeters);

        // Act
        List<Measured> fromFirst = firstCapture.Collect();
        List<Measured> fromSecond = secondCapture.Collect();

        // Assert
        ValueOf(fromFirst, Active).ShouldBe(1);
        ValueOf(fromSecond, Active).ShouldBe(2);
    }

    /// <summary>
    /// Proves that the meter is named after the package and carries the package's version, without the build
    /// metadata after a <c>+</c>.
    /// </summary>
    [Fact]
    public void Meter_Created_HasTheNameAndTheVersionOfThePackage()
    {
        // Arrange
        using TestMeterFactory meters = new();

        // Act
        ServerHarness harness = ServerHarness.Create(meters: meters);

        // Assert
        Meter meter = harness.Server.Metrics.ShouldNotBeNull().Meter;
        meter.Name.ShouldBe("MqttWire.Server");
        meter.Version.ShouldNotBeNullOrEmpty();
        meter.Version.ShouldNotContain('+');
        meter.Scope.ShouldBeSameAs(meters);
    }

    /// <summary>
    /// Gives the one value an instrument gave in a collection, which must have had no tag.
    /// </summary>
    /// <param name="collected">
    /// What the collection gave.
    /// </param>
    /// <param name="instrument">
    /// The name of the instrument.
    /// </param>
    /// <returns>
    /// The value.
    /// </returns>
    private static double ValueOf(List<Measured> collected, string instrument)
    {
        Measured measured = collected.Where(m => m.Instrument == instrument).ShouldHaveSingleItem();
        measured.Tags.ShouldBeEmpty();
        return measured.Value;
    }

    /// <summary>
    /// Collects once and gives the open connections and the away sessions.
    /// </summary>
    /// <param name="capture">
    /// The capture to collect with.
    /// </param>
    /// <returns>
    /// The two values, open connections first.
    /// </returns>
    private static (double Active, double Away) ActiveAndAway(MeterCapture capture)
    {
        List<Measured> collected = capture.Collect();
        return (ValueOf(collected, Active), ValueOf(collected, Away));
    }

    /// <summary>
    /// Builds the CONNECT of client <c>c1</c> with a Session Expiry Interval of 3 seconds.
    /// </summary>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectWithSession(bool cleanStart) =>
        ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00,
            properties: [0x11, 0x00, 0x00, 0x00, 0x03], payload: ServerPackets.Field("c1"u8));
}
