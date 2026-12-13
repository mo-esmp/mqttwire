using System.Net.WebSockets;
using System.Text;
using Microsoft.Extensions.Logging;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of enhanced authentication on the server (MQTT 5, 4.12; the design of 2026-12-13): the exchange of AUTH
/// packets a host runs from <c>OnConnectAsync</c> for a CONNECT that names an Authentication Method, its bounds in
/// bytes, steps and time, and every way it ends.
/// </summary>
public sealed class EnhancedAuthenticationTests
{
    /// <summary>
    /// The event id of the log entry for a host that did not answer in time.
    /// </summary>
    private const int AuthenticationTimedOutEvent = 4;

    /// <summary>
    /// The event id of the log entry for a handler that threw.
    /// </summary>
    private const int HandlerThrewEvent = 15;

    /// <summary>
    /// The event id of the log entry for a client that did not answer a challenge in time.
    /// </summary>
    private const int ExchangeTimedOutEvent = 29;

    /// <summary>
    /// The host's challenge to method "m" with data <c>A1</c>, as the server writes it.
    /// </summary>
    private static readonly byte[] s_challenge = Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 A1");

    /// <summary>
    /// The client's answer to a challenge: AUTH 0x18 with method "m" and data <c>01 02</c>.
    /// </summary>
    private static readonly byte[] s_answer = KnownPackets.AuthContinue;

    /// <summary>
    /// The success CONNACK of an exchange with method "m" whose host gave no final data.
    /// </summary>
    private static readonly byte[] s_connAckWithMethod = Hex.Parse("20 0C 00 00 09 21 01 00 29 00 15 00 01 6D");

    /// <summary>
    /// Gets what a client may not send in place of an answer to a challenge, each with the CONNACK that refuses it.
    /// </summary>
    public static TheoryData<string, byte[], byte[]> NotAnAnswer { get; } = new()
    {
        { "PINGREQ", ClientPackets.PingReq, Refused(MqttReasonCode.ProtocolError) },
        { "PUBLISH", ClientPackets.PublishQoS0, Refused(MqttReasonCode.ProtocolError) },
        { "SUBSCRIBE", ServerPackets.Subscribe, Refused(MqttReasonCode.ProtocolError) },
        { "a second CONNECT", ServerPackets.Connect, Refused(MqttReasonCode.ProtocolError) },
        { "the reserved type 0", Hex.Parse("00 00"), Refused(MqttReasonCode.ProtocolError) },
        { "AUTH success without properties", KnownPackets.Auth, Refused(MqttReasonCode.ProtocolError) },
        { "AUTH success", KnownPackets.AuthSuccess, Refused(MqttReasonCode.ProtocolError) },
        { "AUTH re-authenticate", KnownPackets.AuthReAuthenticate, Refused(MqttReasonCode.ProtocolError) },
        { "AUTH with another method", Hex.Parse("F0 06 18 04 15 00 01 78"), Refused(MqttReasonCode.ProtocolError) },
        { "AUTH with the method in another case", Hex.Parse("F0 06 18 04 15 00 01 4D"), Refused(MqttReasonCode.ProtocolError) },
        { "AUTH with a longer method", Hex.Parse("F0 07 18 05 15 00 02 6D 6D"), Refused(MqttReasonCode.ProtocolError) },
        { "AUTH without a method", Hex.Parse("F0 02 18 00"), Refused(MqttReasonCode.ProtocolError) },
        { "AUTH without a property length", Hex.Parse("F0 01 18"), Refused(MqttReasonCode.MalformedPacket) },
        { "AUTH with the method twice", Hex.Parse("F0 0A 18 08 15 00 01 6D 15 00 01 6D"), Refused(MqttReasonCode.MalformedPacket) },
        { "AUTH with flags", Hex.Parse("F1 00"), Refused(MqttReasonCode.MalformedPacket) },
        { "DISCONNECT with flags", Hex.Parse("E1 00"), Refused(MqttReasonCode.MalformedPacket) },
        { "a length of five bytes", Hex.Parse("F0 FF FF FF FF 01"), Refused(MqttReasonCode.MalformedPacket) },
        { "the header of an AUTH of 16,385 bytes", Hex.Parse("F0 FE 7F"), Refused(MqttReasonCode.PacketTooLarge) },
    };

    /// <summary>
    /// Proves that a CONNECT with an Authentication Method and Authentication Data reaches a host that takes part
    /// with both, and that the host's acceptance at once is answered with a CONNACK that names the method.
    /// </summary>
    [Fact]
    public void Connect_HostAcceptsAtOnce_AnswersConnAckWithTheMethod()
    {
        // Arrange
        ServerHarness harness = Create();
        string? method = null;
        byte[]? data = null;
        object? state = "unset";
        harness.Handler.Connect = (request, _) =>
        {
            method = request.AuthenticationMethod;
            data = request.AuthenticationData.ToArray();
            state = request.AuthenticationState;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m", [0x01, 0x02]));

        // Assert
        connection.TakeWritten().ShouldBe(s_connAckWithMethod);
        method.ShouldBe("m");
        data.ShouldBe([0x01, 0x02]);
        state.ShouldBeNull();
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1", "OnAdmit c1 replaces=-"]);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the final data a host accepts with is carried in the CONNACK, behind the method, as the known
    /// bytes.
    /// </summary>
    [Fact]
    public void Connect_HostAcceptsWithFinalData_CarriesItInConnAck()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(
            MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: new byte[] { 0x01, 0x02 }));
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m"));

        // Assert
        connection.TakeWritten().ShouldBe(KnownPackets.ConnAckWithAuthentication);
    }

    /// <summary>
    /// Proves that a CONNECT without an Authentication Method reaches the host with none, and is answered as it was
    /// before: the option changes nothing for a client that does not use it.
    /// </summary>
    [Fact]
    public void Connect_NoMethod_ReachesTheHostWithNoneAndIsAnsweredAsBefore()
    {
        // Arrange
        ServerHarness harness = Create();
        MqttConnectRequest? seen = null;
        harness.Handler.Connect = (request, _) =>
        {
            seen = request;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ServerPackets.Connect);

        // Assert
        connection.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        MqttConnectRequest request = seen.ShouldNotBeNull();
        request.AuthenticationMethod.ShouldBeNull();
        request.AuthenticationData.IsEmpty.ShouldBeTrue();
        request.AuthenticationState.ShouldBeNull();
    }

    /// <summary>
    /// Proves an exchange of one step: the host's challenge is written as AUTH 0x18 with the method and its data,
    /// the client's answer reaches the same request with its data and the state the host handed over, and the
    /// acceptance is answered with a CONNACK that names the method. The connection is then Active.
    /// </summary>
    [Fact]
    public void Connect_OneChallenge_AsksTheHostAgainWithTheAnswerAndItsState()
    {
        // Arrange
        ServerHarness harness = Create();
        object marker = new();
        List<MqttConnectRequest> requests = [];
        List<byte[]> data = [];
        List<object?> states = [];
        harness.Handler.Connect = (request, _) =>
        {
            requests.Add(request);
            data.Add(request.AuthenticationData.ToArray());
            states.Add(request.AuthenticationState);
            return ValueTask.FromResult(requests.Count == 1
                ? MqttConnectResult.Continue(new byte[] { 0xA1 }, marker)
                : MqttConnectResult.Accept(state: "done", userProperties: null, authenticationData: new byte[] { 0x01, 0x02 }));
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m", [0x07]));
        byte[] challenge = connection.TakeWritten();
        int heldWhileTheClientAnswers = harness.Pool.Outstanding;

        // Act
        connection.DeliverInline(s_answer);
        byte[] connAck = connection.TakeWritten();
        connection.DeliverInline(ClientPackets.PingReq);

        // Assert
        challenge.ShouldBe(s_challenge);
        heldWhileTheClientAnswers.ShouldBe(0);
        connAck.ShouldBe(KnownPackets.ConnAckWithAuthentication);
        requests.Count.ShouldBe(2);
        requests[1].ShouldBeSameAs(requests[0]);
        data.ShouldBe([[0x07], [0x01, 0x02]]);
        states.ShouldBe([null, marker]);
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1", "OnConnectAsync c1", "OnAdmit c1 replaces=-"]);
        connection.Connection.ShouldNotBeNull().State.ShouldBe("done");
        connection.TakeWritten().ShouldBe(ClientPackets.PingResp);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an exchange may take as many steps as the limit allows, eight challenges, and that the host is
    /// accepted on its ninth call; each answer reaches the host with the data of its step.
    /// </summary>
    [Fact]
    public void Connect_EightChallenges_AreAllAnsweredAndTheNinthCallAccepts()
    {
        // Arrange
        ServerHarness harness = Create();
        List<byte> answers = [];
        int calls = 0;
        harness.Handler.Connect = (request, _) =>
        {
            calls++;
            if (calls > 1)
            {
                answers.Add(request.AuthenticationData.Span[0]);
            }

            return ValueTask.FromResult(calls <= ServerLimits.MaxAuthenticationChallenges
                ? MqttConnectResult.Continue(new byte[] { (byte)calls })
                : MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));

        // Act
        List<byte[]> written = [];
        for (int step = 1; step <= ServerLimits.MaxAuthenticationChallenges; step++)
        {
            written.Add(connection.TakeWritten());
            connection.DeliverInline(Auth(MqttReasonCode.ContinueAuthentication, "m", [(byte)(0x10 + step)]));
        }

        // Assert
        for (int step = 1; step <= ServerLimits.MaxAuthenticationChallenges; step++)
        {
            written[step - 1].ShouldBe(Auth(MqttReasonCode.ContinueAuthentication, "m", [(byte)step]));
        }

        connection.TakeWritten().ShouldBe(s_connAckWithMethod);
        answers.ShouldBe([0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18]);
        calls.ShouldBe(ServerLimits.MaxAuthenticationChallenges + 1);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a host that answers with a ninth challenge gets the connection refused with CONNACK 0x83 and its
    /// mistake logged as an error of <c>OnConnectAsync</c>: no ninth challenge is written.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_NinthChallenge_IsTheHostsFaultAndAnswersConnAck0x83()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        for (int step = 1; step < ServerLimits.MaxAuthenticationChallenges; step++)
        {
            connection.DeliverInline(s_answer);
        }

        connection.TakeWritten().Length.ShouldBe(ServerLimits.MaxAuthenticationChallenges * s_challenge.Length);

        // Act
        connection.DeliverInline(s_answer);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.ImplementationSpecificError));
        harness.Handler.Calls.Count.ShouldBe(ServerLimits.MaxAuthenticationChallenges + 1);
        harness.Log.Entries.ShouldContain(static entry =>
            entry.Id.Id == HandlerThrewEvent && entry.Level == LogLevel.Error
            && entry.Exception is InvalidOperationException
            && entry.Message.Contains("OnConnectAsync", StringComparison.Ordinal));
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a challenge, or an acceptance with authentication data, for a client that named no method is the
    /// host's mistake: MQTT cannot carry either, so the connection is refused with CONNACK 0x83 and the mistake is
    /// logged as an error of <c>OnConnectAsync</c>.
    /// </summary>
    /// <param name="challenge">
    /// Whether the host answers with a challenge; otherwise with an acceptance that has data.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Connect_HostAuthenticatesAClientThatNamedNoMethod_AnswersConnAck0x83(bool challenge)
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(challenge
            ? MqttConnectResult.Continue(new byte[] { 0xA1 })
            : MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ServerPackets.Connect);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.ImplementationSpecificError));
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.Log.Entries.ShouldContain(static entry =>
            entry.Id.Id == HandlerThrewEvent && entry.Level == LogLevel.Error
            && entry.Exception is InvalidOperationException);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a host may refuse after a challenge: the CONNACK carries its code and reason string and neither
    /// a method nor data, and the connection is neither admitted nor reported closed.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_HostRefusesAfterAChallenge_AnswersItsCodeWithoutTheMethod()
    {
        // Arrange
        ServerHarness harness = Create();
        int calls = 0;
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(++calls == 1
            ? MqttConnectResult.Continue(new byte[] { 0xA1 })
            : MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized, "no"));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.DeliverInline(s_answer);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Hex.Parse("20 08 00 87 05 1F 00 02 6E 6F"));
        connection.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1", "OnConnectAsync c1"]);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a host that throws on a later call of an exchange gets the connection refused with CONNACK 0x83
    /// and the exception logged.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_HostThrowsAfterAChallenge_AnswersConnAck0x83()
    {
        // Arrange
        ServerHarness harness = Create();
        InvalidOperationException thrown = new("The host failed.");
        int calls = 0;
        harness.Handler.Connect = (_, _) => ++calls == 1
            ? ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }))
            : throw thrown;
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.DeliverInline(s_answer);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.ImplementationSpecificError));
        harness.Log.Entries.ShouldContain(entry => entry.Id.Id == HandlerThrewEvent && entry.Exception == thrown);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a host that does not take part, the default, has a CONNECT with an Authentication Method refused
    /// with CONNACK 0x8C as before, without being asked.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_OptionOff_RefusesAMethodWith0x8CWithoutCallingTheHost()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m", [0x01]));
        await connection.RunEnded();

        // Assert
        harness.Server.Options.EnhancedAuthentication.ShouldBeFalse();
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.BadAuthenticationMethod));
        harness.Handler.Calls.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a method MqttWire does not take, an empty one or one over 256 bytes, is refused with CONNACK 0x8C
    /// although the host takes part, and Authentication Data without a method with 0x82, the protocol error it is;
    /// the host is not asked.
    /// </summary>
    /// <param name="what">
    /// What is wrong with the CONNECT.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("empty")]
    [InlineData("too long")]
    [InlineData("data alone")]
    public async Task Connect_MethodNotAcceptable_IsRefusedWithoutCallingTheHost(string what)
    {
        // Arrange
        ServerHarness harness = Create();
        byte[] connect = what switch
        {
            "empty" => ConnectNaming(string.Empty),
            "too long" => ConnectNaming(new string('m', ServerLimits.MaxAuthenticationMethodBytes + 1)),
            _ => ServerPackets.BuildConnect(flags: 0x02, properties: Hex.Parse("16 00 01 07"), payload: ServerPackets.Field("c1"u8)),
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(connect);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Refused(what == "data alone"
            ? MqttReasonCode.ProtocolError
            : MqttReasonCode.BadAuthenticationMethod));
        harness.Handler.Calls.ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the longest method MqttWire takes, 256 bytes, and one of several bytes a character, run an
    /// exchange: the client's answer is compared with the CONNECT's method byte for byte.
    /// </summary>
    /// <param name="method">
    /// The method.
    /// </param>
    [Theory]
    [InlineData("SCRAM-SHA-256")]
    [InlineData("méthode-日本")]
    [InlineData("256")]
    public void Connect_LongOrNonAsciiMethod_RunsAnExchange(string method)
    {
        // Arrange
        ServerHarness harness = Create();
        if (method == "256")
        {
            method = new string('m', ServerLimits.MaxAuthenticationMethodBytes);
        }

        string? seen = null;
        int calls = 0;
        harness.Handler.Connect = (request, _) =>
        {
            seen = request.AuthenticationMethod;
            return ValueTask.FromResult(++calls == 1
                ? MqttConnectResult.Continue(new byte[] { 0xA1 })
                : MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming(method));
        byte[] challenge = connection.TakeWritten();
        connection.DeliverInline(Auth(MqttReasonCode.ContinueAuthentication, method, [0x01]));

        // Assert
        challenge.ShouldBe(Auth(MqttReasonCode.ContinueAuthentication, method, [0xA1]));
        seen.ShouldBe(method);
        calls.ShouldBe(2);
        byte[] connAck = connection.TakeWritten();
        connAck[0].ShouldBe((byte)0x20);
        connAck.AsSpan().IndexOf(Encoding.UTF8.GetBytes(method)).ShouldBeGreaterThan(0);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a challenge without data is written without an Authentication Data property, and that an answer
    /// without data reaches the host as empty data.
    /// </summary>
    [Fact]
    public void Connect_ChallengeAndAnswerWithoutData_CarryNone()
    {
        // Arrange
        ServerHarness harness = Create();
        int calls = 0;
        int answerLength = -1;
        harness.Handler.Connect = (request, _) =>
        {
            if (++calls == 1)
            {
                return ValueTask.FromResult(MqttConnectResult.Continue(ReadOnlyMemory<byte>.Empty));
            }

            answerLength = request.AuthenticationData.Length;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m", [0x07]));

        // Act
        byte[] challenge = connection.TakeWritten();
        connection.DeliverInline(KnownPackets.AuthContinueWithoutData);

        // Assert
        challenge.ShouldBe(KnownPackets.AuthContinueWithoutData);
        answerLength.ShouldBe(0);
        connection.TakeWritten().ShouldBe(s_connAckWithMethod);
    }

    /// <summary>
    /// Proves that the data the host is given is a copy that a later step does not change: what the host kept from
    /// its first call still reads the CONNECT's data after the client's answer has replaced it in the request.
    /// </summary>
    [Fact]
    public void Connect_DataOfAnEarlierStep_IsNotChangedByALaterOne()
    {
        // Arrange
        ServerHarness harness = Create();
        ReadOnlyMemory<byte> first = default;
        ReadOnlyMemory<byte> second = default;
        harness.Handler.Connect = (request, _) =>
        {
            if (first.IsEmpty)
            {
                first = request.AuthenticationData;
                return ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
            }

            second = request.AuthenticationData;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m", [0x07, 0x08]));
        connection.DeliverInline(s_answer);

        // Assert
        first.ToArray().ShouldBe([0x07, 0x08]);
        second.ToArray().ShouldBe([0x01, 0x02]);
    }

    /// <summary>
    /// Proves that anything a client sends in place of an answer to a challenge but a well-formed AUTH 0x18 with the
    /// CONNECT's method ends the exchange with the CONNACK the design gives it: 0x82 for another packet, another
    /// reason code or another method, 0x81 for a malformed one, and 0x95, from the fixed header alone, for one over
    /// 16,384 bytes. The host is not asked again.
    /// </summary>
    /// <param name="what">
    /// What the client sends, for the failure message.
    /// </param>
    /// <param name="packet">
    /// Its bytes.
    /// </param>
    /// <param name="connAck">
    /// The CONNACK expected.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(NotAnAnswer))]
    public async Task Exchange_NotAnAnswer_IsRefusedWithoutAskingTheHost(string what, byte[] packet, byte[] connAck)
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.DeliverInline(packet);
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(connAck, what);
        connection.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client may give up an exchange with a DISCONNECT: nothing is written back, the connection ends,
    /// and it is neither admitted nor reported closed.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_ClientSendsDisconnect_EndsWithoutAnAnswer()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.DeliverInline(ServerPackets.Disconnect(MqttReasonCode.ImplementationSpecificError));
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBeEmpty();
        connection.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an answer that arrives a byte at a time is put together and reaches the host whole.
    /// </summary>
    [Fact]
    public void Exchange_AnswerInPiecesOfOneByte_ReachesTheHostWhole()
    {
        // Arrange
        ServerHarness harness = Create();
        byte[]? answer = null;
        int calls = 0;
        harness.Handler.Connect = (request, _) =>
        {
            if (++calls == 1)
            {
                return ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
            }

            answer = request.AuthenticationData.ToArray();
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        foreach (byte piece in s_answer)
        {
            connection.DeliverInline([piece]);
        }

        // Assert
        answer.ShouldBe([0x01, 0x02]);
        connection.TakeWritten().ShouldBe(s_connAckWithMethod);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an answer larger than the first read buffer, here 6,000 bytes of data in pieces of 1,000, grows
    /// the buffer, reaches the host whole, and leaves every buffer back in the pool.
    /// </summary>
    [Fact]
    public void Exchange_AnswerOver4096BytesInPieces_GrowsTheBufferAndReturnsIt()
    {
        // Arrange
        ServerHarness harness = Create();
        byte[] large = NewSecret(6_000, seed: 3);
        byte[]? answer = null;
        int calls = 0;
        harness.Handler.Connect = (request, _) =>
        {
            if (++calls == 1)
            {
                return ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
            }

            answer = request.AuthenticationData.ToArray();
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.DeliverInline(Auth(MqttReasonCode.ContinueAuthentication, "m", large), chunkSize: 1_000);

        // Assert
        answer.ShouldBe(large);
        connection.TakeWritten().ShouldBe(s_connAckWithMethod);
        harness.Pool.LargestRent.ShouldBeGreaterThan(ServerLimits.FirstReadBufferBytes);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an answer sent right behind the CONNECT, in the same WebSocket message, is taken as the answer to
    /// the host's challenge without another read, and that packets behind the last answer are handled in order
    /// after the CONNACK.
    /// </summary>
    [Fact]
    public void Exchange_BytesBehindTheConnectAndBehindTheAnswer_AreHandledInOrder()
    {
        // Arrange
        ServerHarness harness = Create();
        int calls = 0;
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(++calls == 1
            ? MqttConnectResult.Continue(new byte[] { 0xA1 })
            : MqttConnectResult.Accept());
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline([.. ConnectNaming("m"), .. s_answer, .. ServerPackets.Subscribe, .. ClientPackets.PingReq]);

        // Assert
        connection.TakeWritten().ShouldBe(
            [.. s_challenge, .. s_connAckWithMethod, .. ServerPackets.SubAckGrantedQoS1, .. ClientPackets.PingResp]);
        calls.ShouldBe(2);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that no buffer is held while the host decides on the client's answer when nothing lies behind it.
    /// </summary>
    [Fact]
    public void Exchange_WhileTheHostDecidesOnAnAnswer_HoldsNoBuffer()
    {
        // Arrange
        ServerHarness harness = Create();
        int calls = 0;
        int heldWhileDeciding = -1;
        harness.Handler.Connect = (_, _) =>
        {
            if (++calls == 1)
            {
                return ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
            }

            heldWhileDeciding = harness.Pool.Outstanding;
            return ValueTask.FromResult(MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));

        // Act
        connection.DeliverInline(s_answer);

        // Assert
        heldWhileDeciding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that authentication data never lies in an array that goes back to the pool: the client's, in its
    /// CONNECT and in an answer that arrives in pieces behind other bytes, is cleared before its buffer is returned,
    /// and the host's, in its challenge and its CONNACK, is never written into a pooled array at all.
    /// </summary>
    [Fact]
    public void Exchange_AuthenticationData_IsInNoArrayReturnedToThePool()
    {
        // Arrange
        ServerHarness harness = Create();
        byte[] fromConnect = NewSecret(32, seed: 1);
        byte[] fromAnswer = NewSecret(5_000, seed: 2);
        byte[] challengeData = NewSecret(32, seed: 4);
        byte[] finalData = NewSecret(32, seed: 5);
        byte[][] secrets = [fromConnect, fromAnswer, challengeData, finalData];
        int returned = 0;
        int leaks = 0;
        harness.Pool.Returning = array =>
        {
            returned++;
            foreach (byte[] secret in secrets)
            {
                if (array.AsSpan().IndexOf(secret.AsSpan(0, 16)) >= 0 || array.AsSpan().IndexOf(secret.AsSpan(16, 16)) >= 0)
                {
                    leaks++;
                }
            }
        };
        int calls = 0;
        bool hostsDataWasRented = false;
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(++calls == 1
            ? MqttConnectResult.Continue(challengeData)
            : MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: finalData));
        harness.Pool.Renting = _ => hostsDataWasRented |= harness.Pool.AnyRented(array =>
            array.AsSpan().IndexOf(challengeData) >= 0 || array.AsSpan().IndexOf(finalData) >= 0);
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m", fromConnect));
        byte[] challenge = connection.TakeWritten();
        connection.DeliverInline(Auth(MqttReasonCode.ContinueAuthentication, "m", fromAnswer), chunkSize: 700);
        byte[] connAck = connection.TakeWritten();
        connection.DeliverInline(ClientPackets.PingReq);

        // Assert
        challenge.ShouldBe(Auth(MqttReasonCode.ContinueAuthentication, "m", challengeData));
        connAck.AsSpan().IndexOf(finalData).ShouldBeGreaterThan(0);
        connection.TakeWritten().ShouldBe(ClientPackets.PingResp);
        returned.ShouldBeGreaterThan(0);
        leaks.ShouldBe(0);
        hostsDataWasRented.ShouldBeFalse();
        harness.Pool.AnyRented(array => array.AsSpan().IndexOf(finalData) >= 0).ShouldBeFalse();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves an exchange whose deadline has passed hands the host no further answer, also when the answer needs
    /// no wait: it came behind the CONNECT, and the deadline passes while the challenge is being written, so
    /// nothing suspends between the challenge and the answer. The client is refused with CONNACK 0x82, and the
    /// host, which would have accepted, is not asked again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_DeadlinePassesBeforeABufferedAnswerIsFramed_RefusesWithoutAskingTheHostAgain()
    {
        // Arrange
        ServerHarness harness = Create();
        CancellationToken exchange = CancellationToken.None;
        int calls = 0;
        harness.Handler.Connect = (_, token) =>
        {
            exchange = token;
            return ValueTask.FromResult(++calls == 1
                ? MqttConnectResult.Continue(new byte[] { 0xA1 })
                : MqttConnectResult.Accept());
        };
        TestConnection connection = harness.Accept();
        bool passed = false;
        connection.Link.Writing = _ =>
        {
            if (passed)
            {
                return;
            }

            // The challenge is being written: the deadline passes now, and its token is cancelled on a thread-pool
            // thread before the write returns.
            passed = true;
            harness.Advance(ServerLimits.AuthenticationDeadline);
            SpinWait.SpinUntil(() => exchange.IsCancellationRequested, TimeSpan.FromSeconds(30)).ShouldBeTrue();
        };

        // Act
        connection.DeliverInline([.. ConnectNaming("m"), .. s_answer]);
        await connection.Link.WhenWrittenAsync(2);
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe([.. s_challenge, .. Refused(MqttReasonCode.ProtocolError)]);
        calls.ShouldBe(1);
        harness.Log.Entries.ShouldContain(static entry => entry.Id.Id == ExchangeTimedOutEvent);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client that does not answer a challenge within the authentication deadline, measured from its
    /// CONNECT, is refused with CONNACK 0x82 and the end is logged for what it is, at whichever step it stops
    /// answering; the run ends when the peer closes, and nothing is reported closed.
    /// </summary>
    /// <param name="answered">
    /// How many challenges the client answers before it stops.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Exchange_ClientDoesNotAnswerAChallengeInTime_AnswersConnAck0x82(int answered)
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        for (int step = 0; step < answered; step++)
        {
            connection.DeliverInline(s_answer);
        }

        connection.TakeWritten().Length.ShouldBe((answered + 1) * s_challenge.Length);
        harness.Advance(ServerLimits.AuthenticationDeadline - ServerLimits.SweepInterval);
        byte[] writtenEarly = connection.TakeWritten();

        // Act
        harness.Advance(ServerLimits.SweepInterval);
        await connection.Link.WhenWrittenAsync(answered + 2);
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        writtenEarly.ShouldBeEmpty();
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.ProtocolError));
        connection.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Log.Entries.ShouldContain(static entry =>
            entry.Id.Id == ExchangeTimedOutEvent && entry.Level == LogLevel.Debug
            && entry.Message.Contains("c1", StringComparison.Ordinal));
        harness.Log.Entries.ShouldNotContain(static entry => entry.Id.Id == AuthenticationTimedOutEvent);
        harness.Handler.Calls.Count.ShouldBe(answered + 1);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client that neither answers the challenge nor the close that follows the deadline has its link
    /// aborted at the close deadline, and the run ends with every buffer back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_ClientAnswersNeitherTheChallengeNorTheClose_IsAbortedAtTheCloseDeadline()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        harness.Advance(ServerLimits.AuthenticationDeadline);
        await connection.Link.WhenWrittenAsync(2);
        bool abortedEarly = connection.Link.IsAborted;

        // Act
        harness.Advance(ServerLimits.CloseDeadline + ServerLimits.SweepInterval);
        await connection.RunEnded();

        // Assert
        abortedEarly.ShouldBeFalse();
        connection.Link.IsAborted.ShouldBeTrue();
        connection.TakeWritten().ShouldBe([.. s_challenge, .. Refused(MqttReasonCode.ProtocolError)]);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the one authentication deadline covers the whole exchange and is not started again by a step: a
    /// host that does not answer its second call is cancelled ten seconds after the CONNECT, six of which the client
    /// took for its answer, and the connection is refused with CONNACK 0x88, logged as the host's failure.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_HostDoesNotAnswerALaterCall_AnswersConnAck0x88TenSecondsAfterTheConnect()
    {
        // Arrange
        ServerHarness harness = Create();
        TaskCompletionSource<MqttConnectResult> never = new();
        CancellationToken first = default;
        CancellationToken second = default;
        int calls = 0;
        harness.Handler.Connect = (_, cancellationToken) =>
        {
            if (++calls == 1)
            {
                first = cancellationToken;
                return ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
            }

            second = cancellationToken;
            return new ValueTask<MqttConnectResult>(never.Task);
        };
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        harness.Advance(TimeSpan.FromSeconds(6));
        connection.DeliverInline(s_answer);
        harness.Advance(TimeSpan.FromSeconds(2));
        bool cancelledEarly = second.IsCancellationRequested;

        // Act
        harness.Advance(TimeSpan.FromSeconds(2));
        await connection.RunEnded();

        // Assert
        second.ShouldBe(first);
        cancelledEarly.ShouldBeFalse();
        second.IsCancellationRequested.ShouldBeTrue();
        connection.TakeWritten().ShouldBe([.. s_challenge, .. Refused(MqttReasonCode.ServerUnavailable)]);
        harness.Log.Entries.ShouldContain(static entry =>
            entry.Id.Id == AuthenticationTimedOutEvent && entry.Level == LogLevel.Error);
        harness.Log.Entries.ShouldNotContain(static entry => entry.Id.Id == ExchangeTimedOutEvent);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a challenge whose write has not ended at the authentication deadline ends the connection with an
    /// abort of the link in place of a CONNACK, which could not be written behind it, and that the run ends once the
    /// write has.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_ChallengeStillBeingWrittenAtTheDeadline_AbortsTheLink()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        TaskCompletionSource aborted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.Link.Aborting = () => aborted.TrySetResult();
        connection.Link.HoldWrites();
        connection.DeliverInline(ConnectNaming("m"));

        // Act
        harness.Advance(ServerLimits.AuthenticationDeadline);
        await aborted.Task.Within("The abort of the link");
        connection.CompleteHeldWrites(new IOException("The link was aborted."));
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBeEmpty();
        connection.Link.ClosedWith.ShouldBeNull();
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a challenge the link fails to write ends the connection as a lost one: the host is not asked
    /// again, nothing more is written, and the run ends.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_ChallengeCannotBeWritten_EndsTheConnection()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.Link.FailWrites(new IOException("The link broke."));

        // Act
        connection.DeliverInline(ConnectNaming("m"));
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBeEmpty();
        connection.Link.IsAborted.ShouldBeTrue();
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a peer that ends the link in place of an answer ends the exchange: nothing is written, and the
    /// run ends with every buffer back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_PeerEndsTheLink_EndsTheConnection()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBeEmpty();
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1"]);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an aborted WebSocket request ends an exchange that waits for the client, without a CONNACK.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Exchange_RequestAbortedWhileTheClientAnswers_EndsWithoutAConnAck()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        await connection.RequestAborted.CancelAsync();
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBeEmpty();
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a server that stops while an exchange waits for the client refuses the connection with CONNACK
    /// 0x8B, and that the stop completes once the peer has ended the link: what the exchange held is released.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopAsync_WhileAnExchangeWaitsForTheClient_AnswersConnAck0x8B()
    {
        // Arrange
        ServerHarness harness = Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }));
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.TakeWritten().ShouldBe(s_challenge);

        // Act
        Task stop = harness.Server.StopAsync();
        await connection.Link.WhenWrittenAsync(2);
        connection.Link.EndFromPeer();
        await stop.Within("The server's stop");
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(Refused(MqttReasonCode.ServerShuttingDown));
        connection.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Log.Entries.ShouldNotContain(static entry => entry.Id.Id == ExchangeTimedOutEvent);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a server that stops while the host decides on a client's answer cancels the host's token and
    /// refuses the connection with CONNACK 0x8B.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopAsync_WhileTheHostDecidesOnAnAnswer_AnswersConnAck0x8B()
    {
        // Arrange
        ServerHarness harness = Create();
        TaskCompletionSource<MqttConnectResult> never = new();
        int calls = 0;
        harness.Handler.Connect = (_, _) => ++calls == 1
            ? ValueTask.FromResult(MqttConnectResult.Continue(new byte[] { 0xA1 }))
            : new ValueTask<MqttConnectResult>(never.Task);
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.DeliverInline(s_answer);

        // Act
        Task stop = harness.Server.StopAsync();
        await stop.Within("The server's stop");
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe([.. s_challenge, .. Refused(MqttReasonCode.ServerShuttingDown)]);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that re-authentication stays out: an AUTH on a connection that authenticated with a method, with any
    /// reason code, is a protocol error that ends the connection with DISCONNECT 0x82.
    /// </summary>
    /// <param name="auth">
    /// The AUTH the client sends on the live connection.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("F0 06 19 04 15 00 01 6D")]
    [InlineData("F0 06 18 04 15 00 01 6D")]
    [InlineData("F0 00")]
    public async Task Auth_OnAConnectionThatAuthenticatedWithAMethod_ClosesWith0x82(string auth)
    {
        // Arrange
        ServerHarness harness = Create();
        int calls = 0;
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(++calls == 1
            ? MqttConnectResult.Continue(new byte[] { 0xA1 })
            : MqttConnectResult.Accept());
        TestConnection connection = harness.Accept();
        connection.DeliverInline(ConnectNaming("m"));
        connection.DeliverInline(s_answer);
        connection.TakeWritten().ShouldBe([.. s_challenge, .. s_connAckWithMethod]);

        // Act
        connection.DeliverInline(Hex.Parse(auth));
        connection.Link.EndFromPeer();
        await connection.RunEnded();

        // Assert
        connection.TakeWritten().ShouldBe(ServerPackets.Disconnect(MqttReasonCode.ProtocolError));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ProtocolError"]);
        calls.ShouldBe(2);
    }

    /// <summary>
    /// Proves that the host's data is bounded where the host hands it over: a challenge or an acceptance with more
    /// than 2,048 bytes throws, and one of exactly 2,048 does not.
    /// </summary>
    [Fact]
    public void ContinueAndAccept_DataOverTheLimit_Throw()
    {
        // Arrange
        byte[] largest = new byte[ServerLimits.MaxAuthenticationDataBytes];
        byte[] tooLong = new byte[ServerLimits.MaxAuthenticationDataBytes + 1];

        // Act
        ArgumentException fromContinue = Should.Throw<ArgumentException>(() => MqttConnectResult.Continue(tooLong));
        ArgumentException fromAccept = Should.Throw<ArgumentException>(() =>
            MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: tooLong));
        MqttConnectResult challenge = MqttConnectResult.Continue(largest, state: "s");
        MqttConnectResult accepted = MqttConnectResult.Accept(state: "s", userProperties: null, authenticationData: largest);

        // Assert
        fromContinue.ParamName.ShouldBe("authenticationData");
        fromAccept.ParamName.ShouldBe("authenticationData");
        challenge.IsContinue.ShouldBeTrue();
        challenge.IsAccepted.ShouldBeFalse();
        challenge.AuthenticationData.Length.ShouldBe(ServerLimits.MaxAuthenticationDataBytes);
        challenge.State.ShouldBe("s");
        accepted.IsAccepted.ShouldBeTrue();
        accepted.IsContinue.ShouldBeFalse();
        accepted.AuthenticationData.Length.ShouldBe(ServerLimits.MaxAuthenticationDataBytes);
    }

    /// <summary>
    /// Proves that the largest challenge a host can hand over, 2,048 bytes of data, is written whole and the largest
    /// final data is carried in the CONNACK.
    /// </summary>
    [Fact]
    public void Connect_LargestHostData_IsWrittenWhole()
    {
        // Arrange
        ServerHarness harness = Create();
        byte[] challengeData = NewSecret(ServerLimits.MaxAuthenticationDataBytes, seed: 6);
        byte[] finalData = NewSecret(ServerLimits.MaxAuthenticationDataBytes, seed: 7);
        int calls = 0;
        harness.Handler.Connect = (_, _) => ValueTask.FromResult(++calls == 1
            ? MqttConnectResult.Continue(challengeData)
            : MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: finalData));
        TestConnection connection = harness.Accept();

        // Act
        connection.DeliverInline(ConnectNaming("m"));
        byte[] challenge = connection.TakeWritten();
        connection.DeliverInline(s_answer);
        byte[] connAck = connection.TakeWritten();

        // Assert
        challenge.ShouldBe(Auth(MqttReasonCode.ContinueAuthentication, "m", challengeData));
        ConnAckCodec.TryDecode(connAck, out ConnAckPacket decoded).ShouldBe(MqttReasonCode.Success);
        decoded.ReasonCode.ShouldBe(MqttReasonCode.Success);
        decoded.Properties.GetString(PropertyId.AuthenticationMethod).ShouldBe("m");
        decoded.Properties.GetBytes(PropertyId.AuthenticationData).ToArray().ShouldBe(finalData);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Creates a harness whose host takes part in enhanced authentication.
    /// </summary>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness Create() =>
        ServerHarness.Create(static options => options.EnhancedAuthentication = true);

    /// <summary>
    /// Builds a CONNECT with client id "c1", keep-alive 30, a clean start and an Authentication Method.
    /// </summary>
    /// <param name="method">
    /// The method; it may be one the server refuses.
    /// </param>
    /// <param name="data">
    /// The Authentication Data, or <see langword="null"/> for no such property.
    /// </param>
    /// <returns>
    /// The packet's bytes.
    /// </returns>
    private static byte[] ConnectNaming(string method, byte[]? data = null)
    {
        byte[] properties = [0x15, .. ServerPackets.Field(Encoding.UTF8.GetBytes(method))];
        if (data is not null)
        {
            properties = [.. properties, 0x16, .. ServerPackets.Field(data)];
        }

        return ServerPackets.BuildConnect(flags: 0x02, properties, payload: ServerPackets.Field("c1"u8));
    }

    /// <summary>
    /// Builds an AUTH packet with the codec, whose bytes the codec's own tests check against known packets.
    /// </summary>
    /// <param name="reasonCode">
    /// The reason code.
    /// </param>
    /// <param name="method">
    /// The Authentication Method.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty for no such property.
    /// </param>
    /// <returns>
    /// The packet's bytes.
    /// </returns>
    private static byte[] Auth(MqttReasonCode reasonCode, string method, ReadOnlySpan<byte> data)
    {
        byte[] utf8 = Encoding.UTF8.GetBytes(method);
        byte[] packet = new byte[AuthCodec.GetSize(utf8, data)];
        AuthCodec.Write(packet, reasonCode, utf8, data);
        return packet;
    }

    /// <summary>
    /// The CONNACK that refuses a connection with a reason code and nothing else.
    /// </summary>
    /// <param name="code">
    /// The reason code.
    /// </param>
    /// <returns>
    /// The packet's bytes.
    /// </returns>
    private static byte[] Refused(MqttReasonCode code) => ServerPackets.ConnAckRefused(code);

    /// <summary>
    /// Makes bytes that can be recognised in an array: no run of them occurs by chance, and none is zero.
    /// </summary>
    /// <param name="length">
    /// How many bytes.
    /// </param>
    /// <param name="seed">
    /// What tells one secret from another.
    /// </param>
    /// <returns>
    /// The bytes.
    /// </returns>
    private static byte[] NewSecret(int length, int seed)
    {
        byte[] secret = new byte[length];
        Random random = new(seed);
        for (int i = 0; i < secret.Length; i++)
        {
            secret[i] = (byte)random.Next(1, 256);
        }

        return secret;
    }
}
