using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using MqttWire.Codec;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests of enhanced authentication in the client (MQTT 5, 4.12; the design of 2026-12-13): the CONNECT with an
/// Authentication Method, the answers to the server's challenges, what the CONNACK must name, and every way the
/// exchange fails.
/// </summary>
public sealed class AuthenticationTests
{
    /// <summary>
    /// The CONNECT of the harness's client with Authentication Method "m" and Authentication Data <c>01 02</c>,
    /// behind the properties it always sends.
    /// </summary>
    private static readonly byte[] s_connect = Hex.Parse(
        "10 26 00 04 4D 51 54 54 05 C2 00 0F 11 21 04 00 27 00 10 00 00 15 00 01 6D 16 00 02 01 02 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// The same CONNECT without Authentication Data.
    /// </summary>
    private static readonly byte[] s_connectWithoutData = Hex.Parse(
        "10 21 00 04 4D 51 54 54 05 C2 00 0F 0C 21 04 00 27 00 10 00 00 15 00 01 6D 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// A CONNACK that accepts the connection and names the method "m".
    /// </summary>
    private static readonly byte[] s_connAck = Hex.Parse("20 07 00 00 04 15 00 01 6D");

    /// <summary>
    /// A CONNACK that accepts the connection, names the method "m" and carries the data <c>09 08</c>.
    /// </summary>
    private static readonly byte[] s_connAckWithData = Hex.Parse("20 0C 00 00 09 15 00 01 6D 16 00 02 09 08");

    /// <summary>
    /// The server's challenge: AUTH 0x18 with method "m" and data <c>A1</c>.
    /// </summary>
    private static readonly byte[] s_challenge = Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 A1");

    /// <summary>
    /// DISCONNECT with reason code 0x83, which the client sends when it cannot answer a challenge.
    /// </summary>
    private static readonly byte[] s_disconnectImplementationSpecific = Hex.Parse("E0 01 83");

    /// <summary>
    /// Gets what a server may not send to a client in an exchange in place of a challenge or a CONNACK that names
    /// the method, each with the DISCONNECT the client answers.
    /// </summary>
    public static TheoryData<string, byte[], byte[]> ServerFaults { get; } = new()
    {
        { "AUTH success", KnownPackets.AuthSuccess, ClientPackets.DisconnectProtocolError },
        { "AUTH success without properties", KnownPackets.Auth, ClientPackets.DisconnectProtocolError },
        { "AUTH re-authenticate", KnownPackets.AuthReAuthenticate, ClientPackets.DisconnectProtocolError },
        { "AUTH with another method", Hex.Parse("F0 06 18 04 15 00 01 78"), ClientPackets.DisconnectProtocolError },
        { "AUTH without a method", Hex.Parse("F0 02 18 00"), ClientPackets.DisconnectProtocolError },
        { "AUTH without a property length", Hex.Parse("F0 01 18"), ClientPackets.DisconnectMalformedPacket },
        { "CONNACK without a method", ClientPackets.ConnAckAccepted, ClientPackets.DisconnectProtocolError },
        { "CONNACK with another method", Hex.Parse("20 07 00 00 04 15 00 01 78"), ClientPackets.DisconnectProtocolError },
        { "CONNACK with data and no method", Hex.Parse("20 07 00 00 04 16 00 01 09"), ClientPackets.DisconnectProtocolError },
    };

    /// <summary>
    /// Proves a client with a method and data writes the known CONNECT, and reports the method and the data of the
    /// accepting CONNACK.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_MethodAndData_WritesTheKnownConnectAndReportsTheServersLastWord()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", authenticationData: new byte[] { 0x01, 0x02 });

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_connAckWithData);

        // Assert
        harness.NextPacket().ShouldBe(s_connect);
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe("m");
        ack.AuthenticationData.ToArray().ShouldBe([0x09, 0x08]);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a client with a method and no data writes no Authentication Data property, and reports empty data for
    /// a CONNACK that carries none.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_MethodWithoutData_WritesNoDataProperty()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m");

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_connAck);

        // Assert
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe("m");
        ack.AuthenticationData.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a client without a method connects as before: the CONNECT of today, no method in the result, and a
    /// CONNACK that names one all the same is accepted and reported.
    /// </summary>
    /// <param name="connAck">
    /// The accepting CONNACK.
    /// </param>
    /// <param name="method">
    /// The method the result reports.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("20 03 00 00 00", null)]
    [InlineData("20 07 00 00 04 15 00 01 6D", "m")]
    public async Task ConnectAsync_NoMethod_ConnectsAsBefore(string connAck, string? method)
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create();

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(Hex.Parse(connAck));

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.Connect);
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe(method);
        ack.AuthenticationData.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an exchange of one step: the callback is given the challenge's data, what it returns is written as the
    /// known AUTH 0x18 with the method, and the CONNACK that follows connects the client.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_OneChallenge_AnswersItAndConnects()
    {
        // Arrange
        List<byte[]> challenges = [];
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: challenge =>
        {
            challenges.Add(challenge.ToArray());
            return new byte[] { 0x01, 0x02 };
        });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.NextPacket().ShouldBe(s_connectWithoutData);

        // Act
        harness.Link.Deliver(s_challenge);
        byte[] answer = harness.NextPacket();
        bool connectedEarly = connect.IsCompleted;
        harness.Link.Deliver(s_connAckWithData);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        answer.ShouldBe(KnownPackets.AuthContinue);
        connectedEarly.ShouldBeFalse();
        challenges.ShouldBe([[0xA1]]);
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationData.ToArray().ShouldBe([0x09, 0x08]);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an exchange of several steps: the callback is called once for each challenge, in order, and each of
    /// its answers is written before the next challenge is handled, also when the challenges and the CONNACK come
    /// in one read.
    /// </summary>
    /// <param name="inOneRead">
    /// Whether the server's packets are delivered together.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConnectAsync_ThreeChallenges_AnswersEachInOrder(bool inOneRead)
    {
        // Arrange
        List<byte> challenges = [];
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: challenge =>
        {
            challenges.Add(challenge[0]);
            return new byte[] { (byte)(challenge[0] + 0x10) };
        });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        byte[][] sent =
        [
            Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 01"),
            Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 02"),
            Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 03"),
            s_connAck,
        ];

        // Act
        if (inOneRead)
        {
            harness.Link.Deliver([.. sent[0], .. sent[1], .. sent[2], .. sent[3]]);
        }
        else
        {
            foreach (byte[] packet in sent)
            {
                harness.Link.Deliver(packet);
            }
        }

        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        challenges.ShouldBe([0x01, 0x02, 0x03]);
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 11"));
        harness.NextPacket().ShouldBe(Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 12"));
        harness.NextPacket().ShouldBe(Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 13"));
    }

    /// <summary>
    /// Proves a challenge without data reaches the callback as an empty span, and an empty answer is written as an
    /// AUTH without an Authentication Data property.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_ChallengeAndAnswerWithoutData_CarryNone()
    {
        // Arrange
        int challengeLength = -1;
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: challenge =>
        {
            challengeLength = challenge.Length;
            return ReadOnlyMemory<byte>.Empty;
        });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.NextPacket().ShouldBe(s_connectWithoutData);

        // Act
        harness.Link.Deliver(KnownPackets.AuthContinueWithoutData);
        byte[] answer = harness.NextPacket();
        harness.Link.Deliver(s_connAck);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        challengeLength.ShouldBe(0);
        answer.ShouldBe(KnownPackets.AuthContinueWithoutData);
        ack.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a challenge that arrives a byte at a time is put together and answered once.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_ChallengeSplitAcrossReads_IsAnsweredOnce()
    {
        // Arrange
        int calls = 0;
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: _ =>
        {
            calls++;
            return new byte[] { 0x01, 0x02 };
        });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();

        // Act
        harness.Link.DeliverInChunks([.. s_challenge, .. s_connAck], chunkSize: 1);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        calls.ShouldBe(1);
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(KnownPackets.AuthContinue);
    }

    /// <summary>
    /// Proves a callback that throws fails the connect with <see cref="MqttClientCloseReason.AuthenticationFailed"/>
    /// and the exception, without throwing from <c>ConnectAsync</c>: the client sends DISCONNECT 0x83 and closes the
    /// link, and <c>OnClosed</c> is not called.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_CallbackThrows_ReturnsAuthenticationFailedWithTheException()
    {
        // Arrange
        CountingPool pool = new();
        InvalidOperationException thrown = new("The application cannot answer.");
        ClientHarness harness = ClientHarness.Create(pool: pool, authenticationMethod: "m", onAuthenticate: _ => throw thrown);
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();

        // Act
        harness.Link.Deliver(s_challenge);
        MqttConnectAck ack = await connect.Within("The connect");
        WebSocketCloseStatus? closedWith = harness.Link.ClosedWith;
        harness.Link.EndFromPeer();

        // Assert
        ack.IsConnected.ShouldBeFalse();
        ack.Failure.ShouldBe(MqttClientCloseReason.AuthenticationFailed);
        ack.ReasonCode.ShouldBe(MqttReasonCode.UnspecifiedError);
        ack.Exception.ShouldBeSameAs(thrown);
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(s_disconnectImplementationSpecific);
        closedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Client.IsConnected.ShouldBeFalse();
        harness.Closed.ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a client that cannot answer for another reason, an answer MQTT cannot carry (over 65,535 bytes) or no
    /// callback at all, fails the connect with <see cref="MqttClientCloseReason.AuthenticationFailed"/> and an
    /// exception that says why, and sends DISCONNECT 0x83.
    /// </summary>
    /// <param name="hasCallback">
    /// Whether the options have a callback, which then returns too many bytes.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConnectAsync_NoAnswerMqttCanCarry_ReturnsAuthenticationFailed(bool hasCallback)
    {
        // Arrange
        byte[] tooLong = new byte[ushort.MaxValue + 1];
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m",
            onAuthenticate: hasCallback ? _ => tooLong : null);
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();

        // Act
        harness.Link.Deliver(s_challenge);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.AuthenticationFailed);
        ack.Exception.ShouldBeOfType<InvalidOperationException>();
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(s_disconnectImplementationSpecific);
        harness.Closed.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves the largest answer MQTT can carry, 65,535 bytes, is written whole.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_LargestAnswer_IsWrittenWhole()
    {
        // Arrange
        byte[] largest = new byte[ushort.MaxValue];
        new Random(7).NextBytes(largest);
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: _ => largest);
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.NextPacket().ShouldBe(s_connectWithoutData);

        // Act
        harness.Link.Deliver(s_challenge);
        byte[] answer = harness.NextPacket();
        harness.Link.Deliver(s_connAck);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        answer.Length.ShouldBe(4 + 1 + 3 + 4 + 3 + largest.Length);
        answer.AsSpan(answer.Length - largest.Length).SequenceEqual(largest).ShouldBeTrue();
    }

    /// <summary>
    /// Proves what a server may not send during an exchange fails the connect with
    /// <see cref="MqttClientCloseReason.ProtocolError"/> and the DISCONNECT the fault calls for: an AUTH with a
    /// reason code other than 0x18 or with another method, a malformed AUTH, and a CONNACK that accepts the
    /// connection without naming the method the CONNECT named. The callback is not called.
    /// </summary>
    /// <param name="what">
    /// What the server sends, for the failure message.
    /// </param>
    /// <param name="packet">
    /// Its bytes.
    /// </param>
    /// <param name="disconnect">
    /// The DISCONNECT expected of the client.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(ServerFaults))]
    public async Task ConnectAsync_ServerFault_ReturnsProtocolErrorAndSendsDisconnect(string what, byte[] packet, byte[] disconnect)
    {
        // Arrange
        int calls = 0;
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: _ =>
        {
            calls++;
            return ReadOnlyMemory<byte>.Empty;
        });

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(packet).Within("The connect");

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ProtocolError, what);
        ack.Exception.ShouldBeNull();
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(disconnect, what);
        calls.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeFalse();
    }

    /// <summary>
    /// Proves a client that named no method takes a challenge for the protocol error it is, as before, and asks no
    /// callback.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_ChallengeForAClientWithoutAMethod_ReturnsProtocolError()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create();

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_challenge).Within("The connect");

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ProtocolError);
        harness.NextPacket().ShouldBe(ClientPackets.Connect);
        harness.NextPacket().ShouldBe(ClientPackets.DisconnectProtocolError);
    }

    /// <summary>
    /// Proves a refusal after a challenge is reported as a refusal, with the server's code and the data its CONNACK
    /// carries.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_RefusedAfterAChallenge_ReturnsTheRefusalWithItsData()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: static _ => new byte[] { 0x01, 0x02 });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.Link.Deliver(s_challenge);

        // Act
        harness.Link.Deliver(Hex.Parse("20 0C 00 87 09 15 00 01 6D 16 00 02 09 08"));
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
        ack.ReasonCode.ShouldBe(MqttReasonCode.NotAuthorized);
        ack.AuthenticationMethod.ShouldBe("m");
        ack.AuthenticationData.ToArray().ShouldBe([0x09, 0x08]);
        harness.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
    }

    /// <summary>
    /// Proves a refusal that names no method, as a server sends that does not know the method (0x8C), is a refusal
    /// and not a protocol error: only an accepting CONNACK must name it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_RefusedWithoutAMethod_ReturnsTheRefusal()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m");

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(ReconnectHarness.ConnAck(0x8C)).Within("The connect");

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
        ack.ReasonCode.ShouldBe(MqttReasonCode.BadAuthenticationMethod);
        ack.AuthenticationMethod.ShouldBeNull();
    }

    /// <summary>
    /// Proves the connect deadline of ten seconds covers the whole exchange and is not started again by a
    /// challenge: a server that sends a challenge after six seconds and nothing more is given up four seconds later.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_NoConnAckWithinTenSecondsOfAnExchange_ReturnsConnectTimedOut()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: static _ => new byte[] { 0x01, 0x02 });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.Time.Advance(TimeSpan.FromSeconds(6));
        harness.Link.Deliver(s_challenge);

        // Act
        harness.Time.Advance(TimeSpan.FromSeconds(4) - TimeSpan.FromTicks(1));
        bool endedEarly = connect.IsCompleted;
        harness.Time.Advance(TimeSpan.FromTicks(1));
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        endedEarly.ShouldBeFalse();
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectTimedOut);
        harness.Link.IsAborted.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an AUTH after the CONNACK, which would be a re-authentication, ends the connection as a protocol
    /// error also for a client that connected with a method.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Auth_AfterTheConnAck_EndsTheConnectionWithProtocolError()
    {
        // Arrange
        int calls = 0;
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: _ =>
        {
            calls++;
            return ReadOnlyMemory<byte>.Empty;
        });
        (await harness.ConnectAsync(s_connAck).Within("The connect")).IsConnected.ShouldBeTrue();
        harness.NextPacket().ShouldBe(s_connectWithoutData);

        // Act
        harness.Link.Deliver(s_challenge);
        harness.Link.EndFromPeer();
        await harness.Client.DisposeAsync().AsTask().Within("The dispose");

        // Assert
        harness.NextPacket().ShouldBe(ClientPackets.DisconnectProtocolError);
        harness.Closed.Count.ShouldBe(1);
        harness.Closed[0].Reason.ShouldBe(MqttClientCloseReason.ProtocolError);
        calls.ShouldBe(0);
    }

    /// <summary>
    /// Proves authentication data lies in no array that goes back to the pool: the client's own, in its CONNECT and
    /// its answer, and the server's, in a challenge that arrives in pieces and grows the receive buffer and in the
    /// CONNACK. Packets after the CONNACK are read as before.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_AuthenticationData_IsInNoArrayReturnedToThePool()
    {
        // Arrange
        byte[] fromConnect = NewSecret(32, seed: 1);
        byte[] fromChallenge = NewSecret(6_000, seed: 2);
        byte[] fromAnswer = NewSecret(32, seed: 3);
        byte[] fromConnAck = NewSecret(32, seed: 4);
        byte[][] secrets = [fromConnect, fromChallenge, fromAnswer, fromConnAck];
        CountingPool pool = new();
        int returned = 0;
        int leaks = 0;
        pool.Returning = array =>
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
        int messages = 0;
        ClientHarness harness = ClientHarness.Create(pool: pool, onMessage: (in MqttPublish _) => messages++,
            authenticationMethod: "m", authenticationData: fromConnect, onAuthenticate: _ => fromAnswer);
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        byte[] challenge = new byte[AuthCodec.GetSize("m"u8, fromChallenge)];
        AuthCodec.Write(challenge, MqttReasonCode.ContinueAuthentication, "m"u8, fromChallenge);
        byte[] connAck = [0x20, 0x2A, 0x00, 0x00, 0x27, 0x15, 0x00, 0x01, 0x6D, 0x16, 0x00, 0x20, .. fromConnAck];

        // Act
        harness.Link.DeliverInChunks([.. challenge, .. connAck[..10]], chunkSize: 700);
        harness.Link.Deliver([.. connAck[10..], .. ClientPackets.PublishQoS0]);
        MqttConnectAck ack = await connect.Within("The connect");
        harness.Link.Deliver(ClientPackets.PublishQoS0);

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationData.ToArray().ShouldBe(fromConnAck);
        messages.ShouldBe(2);
        returned.ShouldBeGreaterThan(0);
        leaks.ShouldBe(0);
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves the server's last word, the Authentication Data of the accepting CONNACK, is handed to
    /// <c>OnAuthenticated</c> once, and that a callback that accepts it lets the connect complete.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_OnAuthenticatedAcceptsTheServersLastWord_Connects()
    {
        // Arrange
        List<byte[]> lastWords = [];
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticated: data =>
        {
            lastWords.Add(data.ToArray());
            return true;
        });

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_connAckWithData).Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationData.ToArray().ShouldBe([0x09, 0x08]);
        lastWords.Count.ShouldBe(1);
        lastWords[0].ShouldBe([0x09, 0x08]);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a server whose last word the application does not accept is not connected to: the connect fails with
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/>, with the exception when the callback threw and
    /// none when it returned <see langword="false"/>, and the client sends DISCONNECT 0x83 and closes the link.
    /// </summary>
    /// <param name="throws">
    /// Whether the callback throws; otherwise it returns <see langword="false"/>.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConnectAsync_OnAuthenticatedDoesNotAcceptTheServer_ReturnsAuthenticationFailed(bool throws)
    {
        // Arrange
        CountingPool pool = new();
        InvalidOperationException thrown = new("The server's signature is wrong.");
        ClientHarness harness = ClientHarness.Create(pool: pool, authenticationMethod: "m",
            onAuthenticated: _ => throws ? throw thrown : false);

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_connAckWithData).Within("The connect");
        WebSocketCloseStatus? closedWith = harness.Link.ClosedWith;
        harness.Link.EndFromPeer();

        // Assert
        ack.IsConnected.ShouldBeFalse();
        ack.Failure.ShouldBe(MqttClientCloseReason.AuthenticationFailed);
        ack.Exception.ShouldBeSameAs(throws ? thrown : null);
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.NextPacket().ShouldBe(s_disconnectImplementationSpecific);
        closedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Client.IsConnected.ShouldBeFalse();
        harness.Closed.ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves a server that has not proved itself is sent nothing a session kept: with a CONNACK that says Session
    /// Present 1 and a last word the application does not accept, the client writes its CONNECT and a DISCONNECT
    /// and no publish again, and the session keeps the publish for a server that does prove itself.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_OnAuthenticatedRefusesAServerThatResumesTheSession_SendsNothingTheSessionKept()
    {
        // Arrange
        MqttClientSession session = new(TimeSpan.FromMinutes(5));
        ClientHarness first = ClientHarness.Create(session: session, authenticationMethod: "m");
        (await first.ConnectAsync(s_connAck).Within("The first connect")).IsConnected.ShouldBeTrue();
        _ = first.Client.PublishAsync("a/b", "hi"u8.ToArray(), MqttQoS.AtLeastOnce);
        first.Link.EndFromPeer();
        await first.Client.DisposeAsync().AsTask().Within("The first client's end");
        ClientHarness second = ClientHarness.Create(session: session, authenticationMethod: "m",
            onAuthenticated: static _ => false);

        // Act: Session Present 1, the method "m" and the data 09 08.
        MqttConnectAck ack = await second.ConnectAsync(Hex.Parse("20 0C 01 00 09 15 00 01 6D 16 00 02 09 08"))
            .Within("The second connect");
        second.Link.EndFromPeer();

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.AuthenticationFailed);
        second.NextPacket()[0].ShouldBe((byte)0x10);
        second.NextPacket().ShouldBe(s_disconnectImplementationSpecific);
        Should.Throw<InvalidOperationException>(() => second.NextPacket());
        session.KeptCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves the read loop waits for the write of an answer before it handles what the server sent behind the
    /// challenge: with a second challenge and the CONNACK in the same read and the answer's write not complete, the
    /// application is not asked for the second answer, so no second answer waits in a rented buffer, and the
    /// connect does not complete; both happen once the write has ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_PacketsBehindAChallengeWhileItsAnswerIsBeingWritten_WaitForTheWrite()
    {
        // Arrange
        int calls = 0;
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m", onAuthenticate: _ =>
        {
            Interlocked.Increment(ref calls);
            return new byte[] { 0x01, 0x02 };
        });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.Link.HoldWrites();

        // Act
        harness.Link.Deliver([.. s_challenge, .. s_challenge, .. s_connAck]);
        int callsWhileHeld = Volatile.Read(ref calls);
        bool completedWhileHeld = connect.IsCompleted;
        harness.Link.CompleteHeldWrites();
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        callsWhileHeld.ShouldBe(1);
        completedWhileHeld.ShouldBeFalse();
        ack.IsConnected.ShouldBeTrue();
        Volatile.Read(ref calls).ShouldBe(2);
        harness.NextPacket().ShouldBe(KnownPackets.AuthContinue);
        harness.NextPacket().ShouldBe(KnownPackets.AuthContinue);
    }

    /// <summary>
    /// Proves an answer whose write fails ends the attempt: the CONNACK that came behind the challenge is not
    /// handled, and the connect fails with <see cref="MqttClientCloseReason.Unreachable"/> and the write's
    /// exception, as it does when the CONNECT's write fails.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_AnAnswersWriteFails_FailsTheConnect()
    {
        // Arrange
        CountingPool pool = new();
        IOException failure = new("The link is gone.");
        ClientHarness harness = ClientHarness.Create(pool: pool, authenticationMethod: "m",
            onAuthenticate: static _ => new byte[] { 0x01, 0x02 });
        Task<MqttConnectAck> connect = harness.Client.ConnectAsync();
        harness.NextPacket().ShouldBe(s_connectWithoutData);
        harness.Link.HoldWrites();

        // Act
        harness.Link.Deliver([.. s_challenge, .. s_connAck]);
        harness.Link.CompleteHeldWrites(failure);
        MqttConnectAck ack = await connect.Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeFalse();
        ack.Failure.ShouldBe(MqttClientCloseReason.Unreachable);
        ack.Exception.ShouldBeSameAs(failure);
        harness.Client.IsConnected.ShouldBeFalse();
        harness.Closed.ShouldBeEmpty();
        pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves the method in the result of an accepted connect is the string of the options, not a second one
    /// decoded from the CONNACK, whose bytes the client has already compared with it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_AcceptedWithTheMethod_ReportsTheStringOfTheOptions()
    {
        // Arrange
        string method = new('m', 1);
        ClientHarness harness = ClientHarness.Create(authenticationMethod: method);

        // Act
        MqttConnectAck ack = await harness.ConnectAsync(s_connAck).Within("The connect");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBeSameAs(method);
    }

    /// <summary>
    /// Proves a connected client does not keep the result of its connect: once the caller has dropped it, the
    /// result, with its copy of the server's Authentication Data, can be collected while the client stays connected.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_ResultDroppedByTheCaller_IsNotKeptByTheConnectedClient()
    {
        // Arrange
        ClientHarness harness = ClientHarness.Create(authenticationMethod: "m");

        // Act
        WeakReference<MqttConnectAck> result = await ConnectAndDropAsync(harness);

        // Assert: the read loop may still be on its way out of the CONNACK's handling, so collect until it is.
        (await result.IsCollectedWithinLimit()).ShouldBeTrue();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves the options of enhanced authentication are checked when the client is created: a method MQTT cannot
    /// carry, data over 65,535 bytes, and data or either callback without a method each throw, naming the options.
    /// </summary>
    /// <param name="what">
    /// What is wrong with the options.
    /// </param>
    [Theory]
    [InlineData("empty method")]
    [InlineData("method with U+0000")]
    [InlineData("method with an unpaired surrogate")]
    [InlineData("method over 65,535 bytes")]
    [InlineData("data over 65,535 bytes")]
    [InlineData("data without a method")]
    [InlineData("callback without a method")]
    [InlineData("verifying callback without a method")]
    public void Constructor_AuthenticationOptionsNotUsable_ThrowsArgumentException(string what)
    {
        // Arrange
        MqttWireClientOptions options = new()
        {
            Uri = new Uri("ws://test/mqtt"),
            ClientId = "c1",
            AuthenticationMethod = what switch
            {
                "empty method" => string.Empty,
                "method with U+0000" => "a\0b",
                "method with an unpaired surrogate" => "a\uD800b",
                "method over 65,535 bytes" => new string('m', ushort.MaxValue + 1),
                "data over 65,535 bytes" => "m",
                _ => null,
            },
            AuthenticationData = what switch
            {
                "data over 65,535 bytes" => new byte[ushort.MaxValue + 1],
                "data without a method" => new byte[] { 0x01 },
                _ => default,
            },
            OnAuthenticate = what == "callback without a method" ? static _ => ReadOnlyMemory<byte>.Empty : null,
            OnAuthenticated = what == "verifying callback without a method" ? static _ => true : null,
        };

        // Act
        ArgumentException exception = Should.Throw<ArgumentException>(() => new MqttWireClient(options));

        // Assert
        exception.ParamName.ShouldBe("options", what);
        exception.Message.ShouldContain("authentication", Case.Insensitive);
    }

    /// <summary>
    /// Proves the largest values MQTT can carry are accepted: a method of 65,535 bytes with data of 65,535 bytes
    /// and a callback, and a method alone.
    /// </summary>
    [Fact]
    public void Constructor_LargestAuthenticationOptions_DoesNotThrow()
    {
        // Arrange
        MqttWireClientOptions largest = new()
        {
            Uri = new Uri("ws://test/mqtt"),
            ClientId = "c1",
            AuthenticationMethod = new string('m', ushort.MaxValue),
            AuthenticationData = new byte[ushort.MaxValue],
            OnAuthenticate = static _ => ReadOnlyMemory<byte>.Empty,
        };
        MqttWireClientOptions methodAlone = new()
        {
            Uri = new Uri("ws://test/mqtt"),
            ClientId = "c1",
            AuthenticationMethod = "m",
        };

        // Act
        Exception? fromLargest = Record.Exception(() => new MqttWireClient(largest));
        Exception? fromMethodAlone = Record.Exception(() => new MqttWireClient(methodAlone));

        // Assert
        fromLargest.ShouldBeNull();
        fromMethodAlone.ShouldBeNull();
    }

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

    /// <summary>
    /// Connects the harness's client with a CONNACK that carries Authentication Data and keeps nothing of the
    /// result but a weak reference; in a method of its own, so that no local of the test holds the result.
    /// </summary>
    /// <param name="harness">
    /// The harness, not yet connected.
    /// </param>
    /// <returns>
    /// A weak reference to the result of the connect.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference<MqttConnectAck>> ConnectAndDropAsync(ClientHarness harness)
    {
        MqttConnectAck ack = await harness.ConnectAsync(s_connAckWithData).Within("The connect");
        ack.IsConnected.ShouldBeTrue();
        return new WeakReference<MqttConnectAck>(ack);
    }
}
