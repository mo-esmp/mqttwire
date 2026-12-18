using System.Diagnostics.Metrics;
using System.Text;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <c>mqttwire.server.connection.refusals</c> (the design of metrics, 5.2, 5.3 and 6.1): every connection the
/// server ends before its admission is counted once, with who refused and the code the CONNACK carried or would have
/// carried, unless it was the client that went; and no tag of any instrument carries what a client or a host wrote.
/// </summary>
public sealed class RefusalMetricsTests
{
    /// <summary>
    /// The name of the counter of the refusals.
    /// </summary>
    private const string Refusals = "mqttwire.server.connection.refusals";

    /// <summary>
    /// The name of the histogram of the ends.
    /// </summary>
    private const string Duration = "mqttwire.server.connection.duration";

    /// <summary>
    /// The key of the tag that says who refused.
    /// </summary>
    private const string RefusalReason = "mqttwire.refusal.reason";

    /// <summary>
    /// The key of the tag of the reason code.
    /// </summary>
    private const string ReasonCode = "mqttwire.reason_code";

    /// <summary>
    /// The text that every client id, topic, user name, authentication data and reason string of the test of the
    /// tags carries.
    /// </summary>
    private const string Marker = "MARKER";

    /// <summary>
    /// The host's challenge to method "m" with data <c>A1</c>, as the server writes it.
    /// </summary>
    private static readonly byte[] s_challenge = Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 A1");

    /// <summary>
    /// Proves that each row of the table of 5.3 is counted once, with its two tags, and that a refusal with no code
    /// of <c>0x80</c> or above has no code tag at all: one scenario for each row, two for <c>protocol_error</c> (a
    /// first packet that is no CONNECT, and a CONNECT of MQTT 3.1.1, which MqttWire's own checks refuse), three for
    /// <c>server_stopping</c> (before any CONNECT, while the host decides, and the host's own refusal in
    /// <c>OnAdmit</c> during the stop), one more for <c>refused_by_host</c> (the host's refusal in
    /// <c>OnConnectAsync</c> during the stop, which stays the host's) and two for <c>server_fault</c> (the run and the
    /// send path).
    /// </summary>
    /// <param name="scenario">
    /// How the connection is refused.
    /// </param>
    /// <param name="reason">
    /// The value of <c>mqttwire.refusal.reason</c>.
    /// </param>
    /// <param name="code">
    /// The value of <c>mqttwire.reason_code</c>, or <see langword="null"/> when the tag is to be missing.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("refusedInConnect", "refused_by_host", "bad_user_name_or_password")]
    [InlineData("refusedInAdmit", "refused_by_host", "not_authorized")]
    [InlineData("connectionLimit", "connection_limit_reached", "quota_exceeded")]
    [InlineData("authenticationTimedOut", "authentication_timed_out", "server_unavailable")]
    [InlineData("exchangeTimedOut", "authentication_exchange_timed_out", "protocol_error")]
    [InlineData("connectTimedOut", "connect_timed_out", null)]
    [InlineData("handlerThrew", "handler_threw", "implementation_specific_error")]
    [InlineData("malformedFirstPacket", "malformed_packet", "malformed_packet")]
    [InlineData("malformedAnswer", "malformed_packet", "malformed_packet")]
    [InlineData("notAConnect", "protocol_error", "protocol_error")]
    [InlineData("unsupportedVersion", "protocol_error", "unsupported_protocol_version")]
    [InlineData("closedByHost", "closed_by_host", "administrative_action")]
    [InlineData("stoppingBeforeConnect", "server_stopping", null)]
    [InlineData("stoppingWhileHostDecides", "server_stopping", "server_shutting_down")]
    [InlineData("stoppingHostRefuses", "server_stopping", "not_authorized")]
    [InlineData("stoppingConnectRefuses", "refused_by_host", "not_authorized")]
    [InlineData("runFaulted", "server_fault", null)]
    [InlineData("sendPathFaulted", "server_fault", null)]
    public async Task Refusal_EachReason_IsCountedOnceWithItsTags(string scenario, string reason, string? code)
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters, scenario == "connectionLimit" ? 1 : null);
        using MeterCapture capture = new(meters);

        // Act
        await RefuseAsync(harness, scenario);

        // Assert
        Measured refusal = RefusalsOf(capture).ShouldHaveSingleItem();
        refusal.Value.ShouldBe(1);
        refusal.Tags[RefusalReason].ShouldBe(reason);
        if (code is null)
        {
            refusal.Tags.Keys.ShouldBe([RefusalReason]);
        }
        else
        {
            refusal.Tags.Keys.ShouldBe([RefusalReason, ReasonCode], ignoreOrder: true);
            refusal.Tags[ReasonCode].ShouldBe(code);
        }

        capture.Pushed().ShouldNotContain(static measured => measured.Instrument == Duration);
    }

    /// <summary>
    /// Proves that a host that refuses with a code MQTT does not define is counted with the code <c>_OTHER</c>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Refusal_CodeMqttDoesNotDefine_IsOther()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Refuse((MqttReasonCode)0xF0));
        TestConnection connection = harness.Accept();

        // Act
        connection.Deliver(ServerPackets.Connect);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAckRefused((MqttReasonCode)0xF0));
        Measured refusal = RefusalsOf(capture).ShouldHaveSingleItem();
        refusal.Tags[RefusalReason].ShouldBe("refused_by_host");
        refusal.Tags[ReasonCode].ShouldBe("_OTHER");
    }

    /// <summary>
    /// Proves that a client that goes before it is admitted is no refusal, and no end either: its link ends before
    /// any CONNECT, or while the host decides, or it sends DISCONNECT in place of an answer to a challenge.
    /// </summary>
    /// <param name="scenario">
    /// How the client goes.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("beforeConnect")]
    [InlineData("whileHostDecides")]
    [InlineData("disconnectInPlaceOfAnAnswer")]
    public async Task Refusal_ClientLeavesFirst_IsNotCounted(string scenario)
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        TestConnection connection = harness.Accept();
        TaskCompletionSource<MqttConnectResult> never = new();
        harness.Handler.Connect = scenario == "whileHostDecides"
            ? (_, _) => new ValueTask<MqttConnectResult>(never.Task)
            : static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));

        // Act
        switch (scenario)
        {
            case "beforeConnect":
                connection.Link.EndFromPeer();
                break;

            case "whileHostDecides":
                connection.Deliver(ServerPackets.Connect);
                await connection.RequestAborted.CancelAsync();
                connection.Link.EndFromPeer();
                break;

            default:
                connection.DeliverInline(ConnectNaming("m", "c1"u8));
                connection.TakeWritten().ShouldBe(s_challenge);
                connection.DeliverInline(ServerPackets.Disconnect(MqttReasonCode.ImplementationSpecificError));
                break;
        }

        await connection.RunEnded();

        // Assert
        capture.Pushed().ShouldBeEmpty();
        harness.Handler.Admitted.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a host that never answers is counted at the authentication deadline: nothing one sweep before it,
    /// one refusal at it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Refusal_HostNeverAnswers_IsCountedAtTheDeadline()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        TaskCompletionSource<MqttConnectResult> never = new();
        harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(never.Task);
        TestConnection connection = harness.Accept();
        connection.Deliver(ServerPackets.Connect);
        harness.Advance(ServerLimits.AuthenticationDeadline - ServerLimits.SweepInterval);
        int before = RefusalsOf(capture).Count;

        // Act
        harness.Advance(ServerLimits.SweepInterval);
        await connection.RunEnded();

        // Assert
        before.ShouldBe(0);
        Measured refusal = RefusalsOf(capture).ShouldHaveSingleItem();
        refusal.Tags[RefusalReason].ShouldBe("authentication_timed_out");
        refusal.Tags[ReasonCode].ShouldBe("server_unavailable");
    }

    /// <summary>
    /// Proves that a host that blocks its calling thread inside <c>OnConnectAsync</c> is counted one close deadline
    /// after the authentication deadline, when the sweep gives up on it: nothing at 10 seconds, one refusal at the
    /// sweep 2 seconds later, while the host's call is still out.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Refusal_HostBlocksItsThread_IsCountedACloseDeadlineLater()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        using BlockedHostTests.BlockedHost host = new(harness);
        TestConnection connection = harness.Accept();
        host.DeliverOnAnotherThread(connection, ServerPackets.Connect);

        // Act
        harness.Advance(ServerLimits.AuthenticationDeadline);
        int atTheDeadline = RefusalsOf(capture).Count;
        harness.Advance(ServerLimits.CloseDeadline);
        List<Measured> aCloseDeadlineLater = RefusalsOf(capture);
        host.Release();
        await connection.RunEnded();

        // Assert
        atTheDeadline.ShouldBe(0);
        Measured refusal = aCloseDeadlineLater.ShouldHaveSingleItem();
        refusal.Tags[RefusalReason].ShouldBe("authentication_timed_out");
        refusal.Tags[ReasonCode].ShouldBe("server_unavailable");
        RefusalsOf(capture).Count.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a connection the host closes from inside its own <c>OnAdmit</c>, and then accepts, is a refusal
    /// with <c>closed_by_host</c> and no end, though the host gets an <c>OnClosed</c> for it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Refusal_ClosedInsideOnAdmit_IsClosedByHost()
    {
        // Arrange
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        harness.Handler.Admit = static (connection, _) =>
        {
            connection.Close(MqttReasonCode.AdministrativeAction);
            return MqttAdmitResult.Accepted;
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.Deliver(ServerPackets.Connect);
        await connection.RunEnded();

        // Assert
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ClosedByHost"]);
        Measured refusal = RefusalsOf(capture).ShouldHaveSingleItem();
        refusal.Tags[RefusalReason].ShouldBe("closed_by_host");
        refusal.Tags[ReasonCode].ShouldBe("administrative_action");
        capture.Pushed().ShouldNotContain(static measured => measured.Instrument == Duration);
    }

    /// <summary>
    /// Proves that a listener that throws breaks no refusal: the client gets the CONNACK it gets without a listener.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Refusal_ListenerThrows_RefusesAllTheSame()
    {
        // Arrange
        (byte[] Written, int Calls) without = await RefuseByHostAsync(throws: false);

        // Act
        (byte[] Written, int Calls) with = await RefuseByHostAsync(throws: true);

        // Assert
        without.Written.ShouldBe(ServerPackets.ConnAckRefused(MqttReasonCode.BadUserNameOrPassword, "no"));
        with.Written.ShouldBe(without.Written);
        with.Calls.ShouldBe(1);
    }

    /// <summary>
    /// Proves that no tag carries what a client or a host wrote: client ids, a topic, a user name, authentication
    /// data and the host's reason strings all carry the text <c>MARKER</c>, over a refusal, an end and a message, and
    /// every key and every value captured, pushed or collected, is one of the lists of 5.3, which the test holds as
    /// literals.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Tags_WhateverTheClientAndTheHostSay_AreFromTheLists()
    {
        // Arrange
        HashSet<string> keys = new(StringComparer.Ordinal)
        {
            "mqttwire.close.reason", "mqttwire.refusal.reason", "mqttwire.reason_code", "network.io.direction",
        };
        HashSet<string> values = new(StringComparer.Ordinal)
        {
            "receive", "transmit",
            "client_disconnected", "connection_lost", "malformed_packet", "protocol_error", "keep_alive_timed_out",
            "partial_packet_timed_out", "write_timed_out", "acknowledgement_timed_out", "outgoing_limit_passed",
            "receive_maximum_passed", "message_too_large_to_send", "taken_over", "closed_by_host", "handler_threw",
            "server_stopping", "session_expired",
            "refused_by_host", "connection_limit_reached", "authentication_timed_out",
            "authentication_exchange_timed_out", "connect_timed_out", "server_fault",
            "unspecified_error", "implementation_specific_error", "unsupported_protocol_version",
            "client_identifier_not_valid", "bad_user_name_or_password", "not_authorized", "server_unavailable",
            "server_busy", "banned", "server_shutting_down", "bad_authentication_method", "keep_alive_timeout",
            "session_taken_over", "topic_filter_invalid", "topic_name_invalid", "packet_identifier_in_use",
            "packet_identifier_not_found", "receive_maximum_exceeded", "topic_alias_invalid", "packet_too_large",
            "message_rate_too_high", "quota_exceeded", "administrative_action", "payload_format_invalid",
            "retain_not_supported", "qos_not_supported", "use_another_server", "server_moved",
            "shared_subscriptions_not_supported", "connection_rate_exceeded", "maximum_connect_time",
            "subscription_identifiers_not_supported", "wildcard_subscriptions_not_supported", "_OTHER",
        };
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        harness.Handler.Connect = static (request, _) => ValueTask.FromResult(request.AuthenticationMethod is null
            ? MqttConnectResult.Accept()
            : MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized, Marker));
        byte[] marker = Encoding.UTF8.GetBytes(Marker);
        TestConnection refused = harness.Accept();
        TestConnection ended = harness.Accept();

        // Act
        refused.DeliverInline(ConnectNaming("m", "MARKER-1"u8, marker));
        ended.Deliver(ServerPackets.BuildConnect(flags: 0x82, properties: [],
            payload: [.. ServerPackets.Field("MARKER-2"u8), .. ServerPackets.Field(marker)]));
        ended.Deliver(ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "MARKER/in"u8, packetIdentifier: 1,
            properties: [], marker));
        MqttWireConnection server = ended.Connection.ShouldNotBeNull();
        server.TrySend(MqttTopic.Create("MARKER/out"), marker, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        server.Close(MqttReasonCode.AdministrativeAction, Marker);
        ended.Link.EndFromPeer();
        await Task.WhenAll(refused.Run, ended.Run).Within("The connections' runs");
        List<Measured> captured = [.. capture.Pushed(), .. capture.Collect()];

        // Assert
        RefusalsOf(capture).ShouldHaveSingleItem().Tags[RefusalReason].ShouldBe("refused_by_host");
        captured.ShouldContain(static measured => measured.Instrument == Duration);
        foreach (Measured measured in captured)
        {
            foreach (KeyValuePair<string, object?> tag in measured.Tags)
            {
                keys.ShouldContain(tag.Key, measured.Instrument);
                string value = tag.Value.ShouldBeOfType<string>();
                values.ShouldContain(value, $"{measured.Instrument} {tag.Key}");
                value.ShouldNotContain(Marker, Case.Insensitive);
            }
        }
    }

    /// <summary>
    /// Drives one connection to the refusal a scenario names, and waits until its run, and the server's stop where
    /// there is one, has completed.
    /// </summary>
    /// <param name="harness">
    /// The harness, from <see cref="Create"/>; for <c>connectionLimit</c> with a limit of one connection.
    /// </param>
    /// <param name="scenario">
    /// The scenario's name, as the theory gives it.
    /// </param>
    /// <returns>
    /// A task that completes when the connection is Closed.
    /// </returns>
    private static async Task RefuseAsync(ServerHarness harness, string scenario)
    {
        TestConnection connection = harness.Accept();
        Task? stop = null;
        TaskCompletionSource<MqttConnectResult> never = new();
        switch (scenario)
        {
            case "refusedInConnect":
                harness.Handler.Connect = static (_, _) =>
                    ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword));
                connection.Deliver(ServerPackets.Connect);
                break;

            case "refusedInAdmit":
                harness.Handler.Admit = static (_, _) => MqttAdmitResult.Refuse(MqttReasonCode.NotAuthorized);
                connection.Deliver(ServerPackets.Connect);
                break;

            case "connectionLimit":
                harness.Connect("c0");
                connection.Deliver(ServerPackets.Connect);
                break;

            case "authenticationTimedOut":
                harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(never.Task);
                connection.Deliver(ServerPackets.Connect);
                harness.Advance(ServerLimits.AuthenticationDeadline);
                break;

            case "exchangeTimedOut":
                harness.Handler.Connect = static (_, _) =>
                    ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
                connection.DeliverInline(ConnectNaming("m", "c1"u8));
                harness.Advance(ServerLimits.AuthenticationDeadline);
                await connection.Link.WhenWrittenAsync(2);
                connection.Link.EndFromPeer();
                break;

            case "connectTimedOut":
                connection.Deliver(ServerPackets.Connect.AsSpan(0, 8));
                harness.Advance(ServerLimits.ConnectDeadline);
                break;

            case "handlerThrew":
                harness.Handler.Connect = static (_, _) => throw new InvalidOperationException("The host's bug.");
                connection.Deliver(ServerPackets.Connect);
                break;

            case "malformedFirstPacket":
                connection.Deliver(Hex.Parse("FF FF FF FF FF"));
                break;

            case "malformedAnswer":
                harness.Handler.Connect = static (_, _) =>
                    ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
                connection.DeliverInline(ConnectNaming("m", "c1"u8));
                connection.DeliverInline(Hex.Parse("F0 01 18"));
                break;

            case "notAConnect":
                connection.Deliver(ClientPackets.PingReq);
                break;

            case "unsupportedVersion":
                connection.Deliver(ServerPackets.ConnectVersion4);
                break;

            case "closedByHost":
                harness.Handler.Admit = static (admitted, _) =>
                {
                    admitted.Close(MqttReasonCode.AdministrativeAction);
                    return MqttAdmitResult.Accepted;
                };
                connection.Deliver(ServerPackets.Connect);
                break;

            case "stoppingBeforeConnect":
                stop = harness.Server.StopAsync();
                break;

            case "stoppingWhileHostDecides":
                harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(never.Task);
                connection.Deliver(ServerPackets.Connect);
                stop = harness.Server.StopAsync();
                break;

            case "stoppingHostRefuses":
                // The stop begins inside OnAdmit, on the thread that holds the registry's lock, which it takes too.
                harness.Handler.Admit = (_, _) =>
                {
                    stop = harness.Server.StopAsync();
                    return MqttAdmitResult.Refuse(MqttReasonCode.NotAuthorized);
                };
                connection.Deliver(ServerPackets.Connect);
                break;

            case "stoppingConnectRefuses":
                // The stop begins inside OnConnectAsync; the host's refusal still comes through, so it stays the host's.
                harness.Handler.Connect = (_, _) =>
                {
                    stop = harness.Server.StopAsync();
                    return ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized));
                };
                connection.Deliver(ServerPackets.Connect);
                break;

            case "runFaulted":
                connection.Link.FailReads(new InvalidOperationException("A bug."));
                break;

            default:
                // The challenge's write stays with the link, and the clock throws as the send path stamps it: a fault
                // inside MqttWire's sending while the connection is Authenticating.
                harness.Handler.Connect = static (_, _) =>
                    ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
                connection.Link.HoldWrites();
                connection.Link.Writing = _ =>
                {
                    connection.Link.Writing = null;
                    harness.Timers.ThrowOnTimestamp(1);
                };
                connection.DeliverInline(ConnectNaming("m", "c1"u8));
                break;
        }

        await connection.RunEnded();
        if (stop is not null)
        {
            await stop.Within("The server's stop");
        }

        // The two faults are told apart by their lines: event 21 for the run, event 20 for the send path.
        int faultEvent = scenario switch
        {
            "runFaulted" => 21,
            "sendPathFaulted" => 20,
            _ => 0,
        };
        if (faultEvent != 0)
        {
            harness.Log.EntriesNow().ShouldContain(entry => entry.Id.Id == faultEvent, scenario);
        }
    }

    /// <summary>
    /// Refuses one connection in <c>OnConnectAsync</c> with 0x86 and the reason string <c>"no"</c>, with a listener
    /// that throws at the refusal or one that does not.
    /// </summary>
    /// <param name="throws">
    /// Whether the listener throws when the refusal is counted.
    /// </param>
    /// <returns>
    /// What was written to the client, and how often the listener was called for the refusal.
    /// </returns>
    private static async Task<(byte[] Written, int Calls)> RefuseByHostAsync(bool throws)
    {
        using TestMeterFactory meters = new();
        ServerHarness harness = Create(meters);
        using MeterCapture capture = new(meters);
        int calls = 0;
        capture.Measuring = instrument =>
        {
            if (instrument.Name != Refusals)
            {
                return;
            }

            Interlocked.Increment(ref calls);
            if (throws)
            {
                throw new InvalidOperationException("The listener's bug.");
            }
        };
        harness.Handler.Connect = static (_, _) =>
            ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "no"));
        TestConnection connection = harness.Accept();
        connection.Deliver(ServerPackets.Connect);
        await connection.RunEnded();
        return (connection.TakeWritten(), Volatile.Read(ref calls));
    }

    /// <summary>
    /// Lists the refusals a capture kept.
    /// </summary>
    /// <param name="capture">
    /// The capture.
    /// </param>
    /// <returns>
    /// The refusals, oldest first.
    /// </returns>
    private static List<Measured> RefusalsOf(MeterCapture capture) =>
        [.. capture.Pushed().Where(static measured => measured.Instrument == Refusals)];

    /// <summary>
    /// Creates a harness whose server takes part in authentication exchanges, with metrics.
    /// </summary>
    /// <param name="meters">
    /// The factory of the server's meter.
    /// </param>
    /// <param name="maxConnections">
    /// The server's limit of connections, or <see langword="null"/> for none.
    /// </param>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness Create(IMeterFactory meters, int? maxConnections = null) =>
        ServerHarness.Create(options =>
        {
            options.EnhancedAuthentication = true;
            options.MaxConnections = maxConnections;
        }, meters: meters);

    /// <summary>
    /// Builds a CONNECT with keep-alive 30, a clean start and an Authentication Method.
    /// </summary>
    /// <param name="method">
    /// The method.
    /// </param>
    /// <param name="clientId">
    /// The client id, UTF-8.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty for no such property.
    /// </param>
    /// <returns>
    /// The packet's bytes.
    /// </returns>
    private static byte[] ConnectNaming(string method, ReadOnlySpan<byte> clientId, ReadOnlySpan<byte> data = default)
    {
        byte[] properties = [0x15, .. ServerPackets.Field(Encoding.UTF8.GetBytes(method))];
        if (!data.IsEmpty)
        {
            properties = [.. properties, 0x16, .. ServerPackets.Field(data)];
        }

        return ServerPackets.BuildConnect(flags: 0x02, properties, payload: ServerPackets.Field(clientId));
    }
}
