using System.Diagnostics.Metrics;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <c>mqttwire.server.connection.duration</c> (the design of metrics, 5.2 to 5.4, 6.1 and 6.2): every end of
/// an admitted connection is one value, recorded once when its end is decided, with how long the connection lasted
/// and the reason the host is told.
/// </summary>
public sealed class EndMetricsTests
{
    /// <summary>
    /// The name of the histogram of the ends.
    /// </summary>
    private const string Duration = "mqttwire.server.connection.duration";

    /// <summary>
    /// The name of the counter of the refusals.
    /// </summary>
    private const string Refusals = "mqttwire.server.connection.refusals";

    /// <summary>
    /// The name of the instrument of the open connections.
    /// </summary>
    private const string Active = "mqttwire.server.connection.active";

    /// <summary>
    /// The key of the tag of an end.
    /// </summary>
    private const string CloseReason = "mqttwire.close.reason";

    /// <summary>
    /// Proves that each way an admitted connection can end, driven through the scenario of the log's test that ends
    /// it that way, is one value of the histogram with its reason as its one tag, and no refusal.
    /// </summary>
    /// <param name="eventId">
    /// The event id of the end, which picks the scenario.
    /// </param>
    /// <param name="reason">
    /// The value of the tag.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(1, "malformed_packet")]
    [InlineData(2, "protocol_error")]
    [InlineData(6, "keep_alive_timed_out")]
    [InlineData(7, "partial_packet_timed_out")]
    [InlineData(8, "write_timed_out")]
    [InlineData(9, "acknowledgement_timed_out")]
    [InlineData(10, "outgoing_limit_passed")]
    [InlineData(11, "receive_maximum_passed")]
    [InlineData(12, "message_too_large_to_send")]
    [InlineData(13, "taken_over")]
    [InlineData(14, "closed_by_host")]
    [InlineData(15, "handler_threw")]
    [InlineData(16, "server_stopping")]
    [InlineData(17, "client_disconnected")]
    [InlineData(18, "connection_lost")]
    public async Task End_EachReason_IsRecordedOnceWithItsTag(int eventId, string reason)
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(EndScenarios.Configure(eventId), meters: meters);
        using MeterCapture capture = new(meters);

        // Act
        await EndScenarios.EndAsync(harness, eventId);

        // Assert
        ReasonsOf(capture).ShouldBe([reason]);
        capture.Pushed().ShouldNotContain(static measured => measured.Instrument == Refusals);
    }

    /// <summary>
    /// Proves that a connection evicted for the server's total of waiting bytes is told
    /// <see cref="MqttCloseReason.OutgoingLimitPassed"/> and recorded with the same reason.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_EvictedForTheServersTotal_IsOutgoingLimitPassed()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingBytes = 65_536;
            options.MaxTotalOutgoingBytes = 65_536;
        }, meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection largest = harness.Connect("c1");
        TestConnection sender = harness.Connect("c2");
        largest.Link.HoldWrites();
        sender.Link.HoldWrites();
        Send(largest, 0).ShouldBe(MqttSendResult.Taken);
        Send(sender, 0).ShouldBe(MqttSendResult.Taken);
        Send(largest, 40_000).ShouldBe(MqttSendResult.Taken);

        // Act
        Send(sender, 30_000).ShouldBe(MqttSendResult.Taken);
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
        ReasonsOf(capture).ShouldBe(["outgoing_limit_passed"]);
    }

    /// <summary>
    /// Proves that a fault inside MqttWire's sending, which the host is told as a lost connection, is recorded as
    /// one too.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_SendPathFaults_IsConnectionLost()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ThrowingPool pool = new();
        ServerHarness harness = ServerHarness.Create(pool: pool, meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect();
        pool.ThrowOnRent(which: 1);

        // Act
        Send(connection, 2).ShouldBe(MqttSendResult.NotOpen);
        await connection.RunEnded();

        // Assert
        pool.HasThrown.ShouldBeTrue();
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ConnectionLost"]);
        ReasonsOf(capture).ShouldBe(["connection_lost"]);
    }

    /// <summary>
    /// Proves that the value is how long the connection lasted from its CONNECT, the host's decision included: the
    /// host takes 3 seconds, the client leaves 5 seconds after its CONNACK, and the value is 8 seconds.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_AfterATime_RecordsHowLongItLasted()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TaskCompletionSource<MqttConnectResult> answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(answer.Task);
        TestConnection connection = harness.Accept();
        connection.Deliver(ServerPackets.Connect);
        harness.Advance(TimeSpan.FromSeconds(3));
        answer.SetResult(MqttConnectResult.Accept());
        await connection.Link.WhenWrittenAsync(1);

        // Act
        harness.Advance(TimeSpan.FromSeconds(5));
        connection.Deliver(ClientPackets.Disconnect);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        Measured end = DurationsOf(capture).ShouldHaveSingleItem();
        end.Value.ShouldBe(8);
        end.Tags[CloseReason].ShouldBe("client_disconnected");
    }

    /// <summary>
    /// Proves that a host that answers at the sweep of the authentication deadline is recorded from its CONNECT: when
    /// its answer comes first, the connection is admitted and its one value is 11 seconds, the 10 of the deadline and
    /// the one it was open; when the cancellation comes first, it is one refusal and no value.
    /// </summary>
    /// <param name="hostFirst">
    /// Whether the host's answer comes before the connect phase sees the cancellation.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task End_HostAnswersAtTheDeadline_RecordsTheWholeTime(bool hostFirst)
    {
        // Arrange
        // A token runs its callbacks in the reverse order of their registration, as in
        // ServerConnectTests.Connect_HostAnswersAtTheSweepOfTheDeadline_WritesExactlyOneConnAck: the host registers
        // before the connect phase waits on the token, the test after it.
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        TaskCompletionSource<MqttConnectResult> answer = new();
        CancellationToken given = default;
        harness.Handler.Connect = (_, cancellationToken) =>
        {
            given = cancellationToken;
            if (!hostFirst)
            {
                cancellationToken.Register(() => answer.TrySetResult(MqttConnectResult.Accept()));
            }

            return new ValueTask<MqttConnectResult>(answer.Task);
        };
        TestConnection connection = harness.Accept();
        connection.Deliver(ServerPackets.Connect);
        if (hostFirst)
        {
            given.Register(() => answer.TrySetResult(MqttConnectResult.Accept()));
        }

        // Act
        harness.Advance(ServerLimits.AuthenticationDeadline);
        await connection.Link.WhenWrittenAsync(1);
        harness.Advance(TimeSpan.FromSeconds(1));
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        List<Measured> durations = DurationsOf(capture);
        List<Measured> refusals = [.. capture.Pushed().Where(static measured => measured.Instrument == Refusals)];
        if (hostFirst)
        {
            connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
            Measured end = durations.ShouldHaveSingleItem();
            end.Value.ShouldBe(11);
            end.Tags[CloseReason].ShouldBe("connection_lost");
            refusals.ShouldBeEmpty();
        }
        else
        {
            connection.TakeWritten().ShouldBe(ServerPackets.ConnAckRefused(MqttReasonCode.ServerUnavailable));
            durations.ShouldBeEmpty();
            refusals.ShouldHaveSingleItem().Tags["mqttwire.refusal.reason"].ShouldBe("authentication_timed_out");
        }
    }

    /// <summary>
    /// Proves that a link that resumes a session lasts from its own CONNECT, not from the session's: the client is
    /// away for an hour, resumes, and leaves 5 seconds later; the resumed link's value is 5 seconds, not 3,605.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_OfAResumedLink_LastsFromItsOwnConnect()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = CreateWithSessions(meters);
        using MeterCapture capture = new(meters);
        TestConnection first = harness.Accept();
        first.Deliver(ConnectWithSession(cleanStart: true, expiry: 7_200));
        first.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        first.Link.EndFromPeer();
        await first.RunEnded();
        harness.Advance(TimeSpan.FromHours(1));
        TestConnection second = harness.Accept();
        second.Deliver(ConnectWithSession(cleanStart: false, expiry: 7_200));
        await second.Link.WhenWrittenAsync(1);

        // Act
        harness.Advance(TimeSpan.FromSeconds(5));
        second.Deliver(ClientPackets.Disconnect);
        await second.RunEnded();

        // Assert
        List<Measured> durations = DurationsOf(capture);
        durations.Count.ShouldBe(2);
        durations[0].Value.ShouldBe(0);
        durations[0].Tags[CloseReason].ShouldBe("connection_lost");
        durations[1].Value.ShouldBe(5);
        durations[1].Tags[CloseReason].ShouldBe("client_disconnected");
    }

    /// <summary>
    /// Proves that a link that ends while its session is kept is recorded with its reason, though the host is told
    /// nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_LinkDropsAndTheSessionIsKept_IsRecordedWithoutOnClosed()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = CreateWithSessions(meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Accept();
        connection.Deliver(ConnectWithSession(cleanStart: true, expiry: 60));
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);

        // Act
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Server.TryGetConnection("c1", out _).ShouldBeTrue();
        ReasonsOf(capture).ShouldBe(["connection_lost"]);
    }

    /// <summary>
    /// Proves the row of 6.2 for an away session that expires: it adds no value to the histogram, though the host is
    /// told of its end; the only value is the one its link added when it dropped.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_AwaySessionExpires_AddsNoDuration()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = CreateWithSessions(meters);
        using MeterCapture capture = new(meters);
        TaskCompletionSource expired = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (_, reason) =>
        {
            if (reason == MqttCloseReason.SessionExpired)
            {
                expired.TrySetResult();
            }
        };
        TestConnection connection = harness.Accept();
        connection.Deliver(ConnectWithSession(cleanStart: true, expiry: 60));
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        connection.Link.EndFromPeer();
        await connection.RunEnded();
        List<string> whileAway = ReasonsOf(capture);

        // Act
        harness.Advance(TimeSpan.FromSeconds(61));
        await expired.Task.Within("OnClosed of the expired session");

        // Assert
        whileAway.ShouldBe(["connection_lost"]);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 SessionExpired"]);
        harness.Server.TryGetConnection("c1", out _).ShouldBeFalse();
        ReasonsOf(capture).ShouldBe(["connection_lost"]);
    }

    /// <summary>
    /// Proves that a client that resumes its session while its old link is still open has the old link recorded as
    /// taken over, once, and nothing for the new one while it is open. The host's call for the new link is waited for.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_ResumedOverAnOpenLink_IsTakenOverForTheOldLink()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = CreateWithSessions(meters);
        using MeterCapture capture = new(meters);
        TestConnection first = harness.Accept();
        first.Deliver(ConnectWithSession(cleanStart: true, expiry: 60));
        first.TakeWritten().ShouldBe(ServerPackets.ConnAck);

        // The new link tells the host after its CONNACK is with the link, on the thread that resumed the session: the
        // written CONNACK does not order that call before the assertions, so the test waits for the call itself.
        TaskCompletionSource resumed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (_, reason) =>
        {
            if (reason == MqttCloseReason.SessionResumed)
            {
                resumed.TrySetResult();
            }
        };

        // Act
        TestConnection second = harness.Accept();
        second.Deliver(ConnectWithSession(cleanStart: false, expiry: 60));
        byte[] writtenToFirst = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();
        await second.Link.WhenWrittenAsync(1);
        await resumed.Task.Within("OnClosed with SessionResumed");

        // Assert
        writtenToFirst.ShouldBe(ServerPackets.Disconnect(MqttReasonCode.SessionTakenOver));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 SessionResumed"]);
        ReasonsOf(capture).ShouldBe(["taken_over"]);
    }

    /// <summary>
    /// Proves the last row of 6.2: a client that comes back while its old link is open, and whose session expires
    /// before it could resume, has both links recorded: the old one as taken over, the new one with the session's
    /// reason, <c>session_expired</c>, which the host is told for both connection objects. The sweep that expires the
    /// session runs as soon as the session is away, before the new link can take it; the report for the first
    /// connection object, which the thread pool makes, is waited for.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_SessionExpiresWhileItsClientWaitsToResume_RecordsBothLinks()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = CreateWithSessions(meters);
        using MeterCapture capture = new(meters);
        TestConnection first = harness.Accept();
        first.Deliver(ConnectWithSession(cleanStart: true, expiry: 1));
        first.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        MqttWireConnection handle = first.Connection.ShouldNotBeNull();
        ServerSession session = handle.Session.ShouldNotBeNull();
        ConnectionRegistry registry = harness.Server.Registry;

        // The session's end is reported for the first connection object from a work item of the thread pool, after
        // the sweep that ends it: nothing else orders that report before the assertions, so the test waits for it.
        TaskCompletionSource reported = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Closed = (closed, _) =>
        {
            if (ReferenceEquals(closed, handle))
            {
                reported.TrySetResult();
            }
        };
        TestConnection second = harness.Accept();
        second.Deliver(ConnectWithSession(cleanStart: false, expiry: 1));
        int swept = 0;

        // The first reading of the clock, on any thread, that finds the session away and holds neither the registry's
        // lock nor the session's runs the sweep: at the latest the waiting link's, which comes before it takes the
        // session. The sweep is one interval, 2 seconds, past the moment the session went away, beyond its 1 second.
        harness.Timers.ReadingTimestamp = () =>
        {
            if (registry.AwayNow == 1 && !registry.Gate.IsHeldByCurrentThread && !session.Gate.IsHeldByCurrentThread
                && Interlocked.Exchange(ref swept, 1) == 0)
            {
                harness.Timers.ReadingTimestamp = null;
                harness.Time.Advance(ServerLimits.SweepInterval);
            }
        };

        // Act
        first.Link.EndFromPeer();
        await first.RunEnded();
        await second.RunEnded();
        await reported.Task.Within("OnClosed of the expired session's first connection object");

        // Assert
        Volatile.Read(ref swept).ShouldBe(1);
        second.TakeWritten().ShouldBeEmpty();
        harness.ClosedCalls().ShouldBe(["OnClosed c1 SessionExpired", "OnClosed c1 SessionExpired"]);
        ReasonsOf(capture).ShouldBe(["taken_over", "session_expired"], ignoreOrder: true);
        capture.Pushed().ShouldNotContain(static measured => measured.Instrument == Refusals);
    }

    /// <summary>
    /// Proves that a connection admitted and then taken over before its CONNACK was written is an end, not a
    /// refusal: the connection it replaced and it are each recorded as taken over, nothing is refused, and the one
    /// that took it over is the one open connection.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_ClosedBeforeItsConnAckIsWritten_IsRecorded()
    {
        // Arrange
        // As in AdmissionTests.Admit_TakenOverBeforeItsConnAck_GetsNoMqttPacket: the third connection is connected,
        // inline, when the first's DISCONNECT goes back to the pool, between the second's admission and its CONNACK.
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        harness.Connect();
        bool armed = false;
        harness.Handler.Admit = (_, existing) =>
        {
            if (!armed && existing is not null)
            {
                armed = true;
                harness.Pool.Returning = _ =>
                {
                    harness.Pool.Returning = null;
                    harness.Connect();
                };
            }

            return MqttAdmitResult.Accepted;
        };
        TestConnection second = harness.Accept();

        // Act
        second.Deliver(ServerPackets.Connect);
        await second.RunEnded();

        // Assert
        second.TakeWritten().ShouldBeEmpty();
        ReasonsOf(capture).ShouldBe(["taken_over", "taken_over"]);
        capture.Pushed().ShouldNotContain(static measured => measured.Instrument == Refusals);
        capture.Collect().Where(static measured => measured.Instrument == Active).ShouldHaveSingleItem().Value
            .ShouldBe(1);
    }

    /// <summary>
    /// Proves that the end is recorded before the host is told of it: the host's <c>OnClosed</c> finds the one value
    /// in the capture.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_IsThereWhenOnClosedIsCalled()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        int seen = -1;
        harness.Handler.Closed = (_, _) => seen = DurationsOf(capture).Count;
        TestConnection connection = harness.Connect();

        // Act
        connection.Deliver(ClientPackets.Disconnect);
        await connection.RunEnded();

        // Assert
        seen.ShouldBe(1);
    }

    /// <summary>
    /// Proves that the end is recorded where no lock of the server is held: a listener that asks the server, from
    /// another thread, for its number of connections and for the connection of the client id, and sends to the
    /// closing connection, which takes its send path's lock, gets its answers, and the run ends.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_ListenerAsksTheServer_GetsItsAnswer()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        using ManualResetEventSlim answered = new();
        int count = -1;
        bool found = false;
        MqttSendResult? sent = null;
        bool inTime = false;
        TestConnection connection = harness.Connect();
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        capture.Measuring = instrument =>
        {
            if (instrument.Name != Duration)
            {
                return;
            }

            // A thread of its own, not one of the pool, which a loaded run can keep busy: only a lock the recording
            // thread holds can keep the answer from coming.
            Thread asking = new(() =>
            {
                count = harness.Server.ConnectionCount;
                found = harness.Server.TryGetConnection("c1", out _);
                sent = server.TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtMostOnce);
                answered.Set();
            })
            {
                IsBackground = true,
            };
            asking.Start();

            // Bounded, so that an answer that waits for a lock the recording thread holds fails the test.
            inTime = answered.Wait(BoundedWaits.Limit);
        };

        // Act
        connection.Deliver(ClientPackets.Disconnect);
        await connection.RunEnded();

        // Assert
        inTime.ShouldBeTrue("The server did not answer the listener.");
        count.ShouldBe(1);
        found.ShouldBeTrue();
        sent.ShouldBe(MqttSendResult.NotOpen);
        DurationsOf(capture).ShouldHaveSingleItem();
    }

    /// <summary>
    /// Proves that a listener that throws breaks nothing: an end decided by the sweep writes the same packets, the
    /// same log lines and the same <c>OnClosed</c> as without a listener, and the listener is called once.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_ListenerThrows_ClosesAllTheSame()
    {
        // Arrange
        (byte[] Written, List<int> Events, List<string> Closed, int Calls) without =
            await KeepAliveEndAsync(throws: false);

        // Act
        (byte[] Written, List<int> Events, List<string> Closed, int Calls) with =
            await KeepAliveEndAsync(throws: true);

        // Assert
        without.Written.ShouldBe(ServerPackets.Disconnect(MqttReasonCode.KeepAliveTimeout));
        with.Written.ShouldBe(without.Written);
        with.Events.ShouldBe(without.Events);
        with.Closed.ShouldBe(without.Closed);
        with.Calls.ShouldBe(1);
    }

    /// <summary>
    /// Proves that what waited behind a write is back in its pools before the end is recorded: a connection whose
    /// write is held, with 10 messages behind it, passes the write deadline, and a listener held inside the record
    /// finds no delivery waiting and the queue back in its pool.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task End_WhileTheListenerIsHeld_WhatWaitedIsBackInThePools()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerPools defaults = new();
        CountingObjectPool<WaitingDeliveries> waiting = new(defaults.Waiting);
        ServerHarness harness = ServerHarness.Create(pools: new ServerPools(waiting, defaults.Records), meters: meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Connect();
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();
        for (int i = 0; i <= 10; i++)
        {
            Send(connection, 2).ShouldBe(MqttSendResult.Taken);
        }

        int waitingBefore = server.GetCounts().WaitingDeliveries;
        int queuesBefore = waiting.Outstanding;
        int waitingInside = -1;
        int queuesInside = -1;
        capture.Measuring = instrument =>
        {
            if (instrument.Name == Duration)
            {
                waitingInside = server.GetCounts().WaitingDeliveries;
                queuesInside = waiting.Outstanding;
            }
        };

        // Act
        harness.Advance(ServerLimits.WriteDeadline + ServerLimits.SweepInterval);
        connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        await connection.RunEnded();

        // Assert
        waitingBefore.ShouldBe(10);
        queuesBefore.ShouldBe(1);
        waitingInside.ShouldBe(0);
        queuesInside.ShouldBe(0);
        ReasonsOf(capture).ShouldBe(["write_timed_out"]);
    }

    /// <summary>
    /// Runs a connection to its keep-alive deadline, which the sweep decides, with a listener that throws at the end
    /// or one that does not, and then lets the client end the link.
    /// </summary>
    /// <param name="throws">
    /// Whether the listener throws when the end is recorded.
    /// </param>
    /// <returns>
    /// What was written to the client after its CONNACK, the event ids of the log, the <c>OnClosed</c> calls, and
    /// how often the listener was called for the end.
    /// </returns>
    private static async Task<(byte[] Written, List<int> Events, List<string> Closed, int Calls)> KeepAliveEndAsync(
        bool throws)
    {
        using TestMeterFactory meters = new();
        ServerHarness harness = ServerHarness.Create(meters: meters);
        using MeterCapture capture = new(meters);
        int calls = 0;
        capture.Measuring = instrument =>
        {
            if (instrument.Name != Duration)
            {
                return;
            }

            Interlocked.Increment(ref calls);
            if (throws)
            {
                throw new InvalidOperationException("The listener's bug.");
            }
        };
        TestConnection connection = harness.Connect();
        harness.Advance(TimeSpan.FromSeconds(46));
        byte[] written = connection.TakeWritten();
        connection.Link.EndFromPeer();
        await connection.RunEnded();
        return (written, [.. harness.Log.EntriesNow().Select(static entry => entry.Id.Id)], harness.ClosedCalls(),
            Volatile.Read(ref calls));
    }

    /// <summary>
    /// Lists the values of the histogram of the ends a capture kept.
    /// </summary>
    /// <param name="capture">
    /// The capture.
    /// </param>
    /// <returns>
    /// The values, oldest first.
    /// </returns>
    private static List<Measured> DurationsOf(MeterCapture capture) =>
        [.. capture.Pushed().Where(static measured => measured.Instrument == Duration)];

    /// <summary>
    /// Lists the reasons of the ends a capture kept, each of which must have that one tag and nothing else.
    /// </summary>
    /// <param name="capture">
    /// The capture.
    /// </param>
    /// <returns>
    /// The values of the tag, oldest first.
    /// </returns>
    private static List<string> ReasonsOf(MeterCapture capture)
    {
        List<string> reasons = [];
        foreach (Measured end in DurationsOf(capture))
        {
            end.Tags.Keys.ShouldBe([CloseReason]);
            reasons.Add(end.Tags[CloseReason].ShouldBeOfType<string>());
        }

        return reasons;
    }

    /// <summary>
    /// Sends a QoS 0 message of a given length to the topic of the harness.
    /// </summary>
    /// <param name="connection">
    /// The connection to send to, admitted.
    /// </param>
    /// <param name="payloadLength">
    /// The length of the payload.
    /// </param>
    /// <returns>
    /// What <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> answered.
    /// </returns>
    private static MqttSendResult Send(TestConnection connection, int payloadLength) =>
        connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, new byte[payloadLength],
            MqttQoS.AtMostOnce);

    /// <summary>
    /// Creates a harness whose server keeps sessions for up to two hours.
    /// </summary>
    /// <param name="meters">
    /// The factory of the server's meter.
    /// </param>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness CreateWithSessions(IMeterFactory meters) =>
        ServerHarness.Create(static options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(2), meters: meters);

    /// <summary>
    /// Builds the CONNECT of client <c>c1</c> with a Session Expiry Interval.
    /// </summary>
    /// <param name="cleanStart">
    /// The Clean Start flag.
    /// </param>
    /// <param name="expiry">
    /// The Session Expiry Interval, in seconds.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] ConnectWithSession(bool cleanStart, uint expiry) =>
        ServerPackets.BuildConnect(flags: cleanStart ? (byte)0x02 : (byte)0x00,
            properties: [0x11, (byte)(expiry >> 24), (byte)(expiry >> 16), (byte)(expiry >> 8), (byte)expiry],
            payload: ServerPackets.Field("c1"u8));
}
