using System.Text;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using MQTTnet.Server.EnhancedAuthentication;
using MqttWire.TestHost;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Proves enhanced authentication (MQTT 5, 4.12) against an independent implementation, over real WebSockets on
/// loopback: an MQTTnet client completes a challenge and response exchange with MqttWire's server, MqttWire's client
/// completes one with MQTTnet's broker, and the two halves of MqttWire complete one with each other. The method is
/// the test host's <see cref="ExactTopicHandler.ChallengeMethod"/>: the challenge is <c>c:</c> and the CONNECT's
/// data, the answer <c>r:</c> and the challenge, and the server's last word <c>ok</c>.
/// </summary>
public sealed class AuthenticationInteropTests
{
    /// <summary>
    /// The fail-safe wait for something that is expected to happen; a passing test never waits this long.
    /// </summary>
    private static readonly TimeSpan s_failSafe = ServerHost.FailSafe;

    /// <summary>
    /// Proves an MQTTnet client that names the host's method and answers its challenge is accepted by MqttWire's
    /// server, is given the method and the host's last word with the CONNACK, and has a connection that works.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_MqttNetClientAnswersTheChallenge_IsAcceptedByTheServer()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.EnhancedAuthentication = true);
        IMqttClient client = host.CreateMqttNetClient();
        Responder responder = new(wrong: false);
        MqttClientOptions options = host.CreateMqttNetOptions("net-auth")
            .WithEnhancedAuthentication(ExactTopicHandler.ChallengeMethod, "hello"u8.ToArray())
            .WithEnhancedAuthenticationHandler(responder)
            .Build();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(options).WaitAsync(s_failSafe);
        await client.PingAsync().WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.Success);
        result.AuthenticationMethod.ShouldBe(ExactTopicHandler.ChallengeMethod);
        Encoding.UTF8.GetString(result.AuthenticationData).ShouldBe("ok");
        responder.Challenges.ShouldBe(["c:hello"]);
        host.Server.TryGetConnection("net-auth", out _).ShouldBeTrue();
    }

    /// <summary>
    /// Proves an MQTTnet client whose answer to the challenge is wrong is refused by the host with "not
    /// authorized", and is not connected.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_MqttNetClientAnswersWrongly_IsRefusedWithNotAuthorized()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.EnhancedAuthentication = true);
        IMqttClient client = host.CreateMqttNetClient();
        MqttClientOptions options = host.CreateMqttNetOptions("net-auth")
            .WithEnhancedAuthentication(ExactTopicHandler.ChallengeMethod, "hello"u8.ToArray())
            .WithEnhancedAuthenticationHandler(new Responder(wrong: true))
            .Build();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(options).WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.NotAuthorized);
        client.IsConnected.ShouldBeFalse();
        host.Server.TryGetConnection("net-auth", out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves a server whose host does not take part in enhanced authentication, the default, refuses an MQTTnet
    /// client that names a method with "bad authentication method", as before.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_MqttNetClientNamesAMethodToAHostThatTakesNoPart_IsRefusedWithBadAuthenticationMethod()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient client = host.CreateMqttNetClient();
        MqttClientOptions options = host.CreateMqttNetOptions("net-auth")
            .WithEnhancedAuthentication(ExactTopicHandler.ChallengeMethod, "hello"u8.ToArray())
            .WithEnhancedAuthenticationHandler(new Responder(wrong: false))
            .Build();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(options).WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.BadAuthenticationMethod);
        client.IsConnected.ShouldBeFalse();
    }

    /// <summary>
    /// Proves MqttWire's client completes a challenge and response exchange with MQTTnet's broker: its CONNECT
    /// carries the method and the data, its callback answers the broker's challenge, and the broker's last word is
    /// handed to <c>OnAuthenticated</c> and is in the result of the connect. The connection then carries a message.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_MqttWireClientAnswersTheChallenge_IsAcceptedByMqttNetBroker()
    {
        // Arrange
        await using MqttNetBroker broker = await MqttNetBroker.StartAsync(authenticate: ChallengeAsync);
        Inbox<MqttQoS> inbox = new();
        List<string> challenges = [];
        List<string> lastWords = [];
        await using MqttWireClient client = new(new MqttWireClientOptions
        {
            Uri = broker.WebSocketUri,
            ClientId = "wire-auth",
            AuthenticationMethod = ExactTopicHandler.ChallengeMethod,
            AuthenticationData = "hello"u8.ToArray(),
            OnAuthenticate = challenge =>
            {
                challenges.Add(Encoding.UTF8.GetString(challenge));
                return (byte[])[.. "r:"u8, .. challenge];
            },
            OnAuthenticated = lastWord =>
            {
                lastWords.Add(Encoding.UTF8.GetString(lastWord));
                return true;
            },
            OnMessage = (in MqttPublish message) =>
                inbox.Add(new Received<MqttQoS>(message.GetTopic(), Encoding.UTF8.GetString(message.Payload), message.QoS)),
        });

        // Act
        MqttConnectAck ack = await client.ConnectAsync().WaitAsync(s_failSafe);
        (await client.SubscribeAsync("t/1", MqttQoS.AtLeastOnce).AsTask().WaitAsync(s_failSafe)).IsSuccess.ShouldBeTrue();
        await client.PublishAsync("t/1", "hi"u8.ToArray(), MqttQoS.AtLeastOnce).AsTask().WaitAsync(s_failSafe);
        Received<MqttQoS> received = await inbox.NextAsync();

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe(ExactTopicHandler.ChallengeMethod);
        Encoding.UTF8.GetString(ack.AuthenticationData.Span).ShouldBe("ok");
        challenges.ShouldBe(["c:hello"]);
        lastWords.ShouldBe(["ok"]);
        received.Payload.ShouldBe("hi");
    }

    /// <summary>
    /// Proves a refusal by MQTTnet's broker after the exchange, for a wrong answer, reaches MqttWire's client as a
    /// refused connect with "not authorized".
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_MqttWireClientAnswersWrongly_IsRefusedByMqttNetBroker()
    {
        // Arrange
        await using MqttNetBroker broker = await MqttNetBroker.StartAsync(authenticate: ChallengeAsync);
        await using MqttWireClient client = new(new MqttWireClientOptions
        {
            Uri = broker.WebSocketUri,
            ClientId = "wire-auth",
            AuthenticationMethod = ExactTopicHandler.ChallengeMethod,
            AuthenticationData = "hello"u8.ToArray(),
            OnAuthenticate = static _ => "wrong"u8.ToArray(),
        });

        // Act
        MqttConnectAck ack = await client.ConnectAsync().WaitAsync(s_failSafe);

        // Assert
        ack.IsConnected.ShouldBeFalse();
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
        ack.ReasonCode.ShouldBe(MqttReasonCode.NotAuthorized);
    }

    /// <summary>
    /// Proves the two halves of MqttWire complete an exchange with each other, and that the connection then carries
    /// a message; a client whose answer is wrong is refused with the host's code and reason string.
    /// </summary>
    /// <param name="wrong">
    /// Whether the client's answer is wrong.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConnectAsync_MqttWireClientAgainstMqttWireServer_CompletesTheExchange(bool wrong)
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.EnhancedAuthentication = true);
        Inbox<MqttQoS> inbox = new();
        await using MqttWireClient client = new(new MqttWireClientOptions
        {
            Uri = host.WebSocketUri,
            ClientId = "wire-auth",
            AuthenticationMethod = ExactTopicHandler.ChallengeMethod,
            AuthenticationData = "hello"u8.ToArray(),
            OnAuthenticate = challenge => wrong ? "wrong"u8.ToArray() : (byte[])[.. "r:"u8, .. challenge],
            OnMessage = (in MqttPublish message) =>
                inbox.Add(new Received<MqttQoS>(message.GetTopic(), Encoding.UTF8.GetString(message.Payload), message.QoS)),
        });

        // Act
        MqttConnectAck ack = await client.ConnectAsync().WaitAsync(s_failSafe);

        // Assert
        if (wrong)
        {
            ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
            ack.ReasonCode.ShouldBe(MqttReasonCode.NotAuthorized);
            ack.ReasonString.ShouldBe("The answer to the challenge is wrong.");
            host.Server.TryGetConnection("wire-auth", out _).ShouldBeFalse();
            return;
        }

        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe(ExactTopicHandler.ChallengeMethod);
        Encoding.UTF8.GetString(ack.AuthenticationData.Span).ShouldBe("ok");
        (await client.SubscribeAsync("t/1", MqttQoS.AtLeastOnce).AsTask().WaitAsync(s_failSafe)).IsSuccess.ShouldBeTrue();
        await client.PublishAsync("t/1", "hi"u8.ToArray(), MqttQoS.AtLeastOnce).AsTask().WaitAsync(s_failSafe);
        (await inbox.NextAsync()).Payload.ShouldBe("hi");
    }

    /// <summary>
    /// Proves a client of MqttWire's that names a method the host does not know is refused with "bad authentication
    /// method", without a challenge.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ConnectAsync_MethodTheHostDoesNotKnow_IsRefusedWithBadAuthenticationMethod()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.EnhancedAuthentication = true);
        int challenges = 0;
        await using MqttWireClient client = new(new MqttWireClientOptions
        {
            Uri = host.WebSocketUri,
            ClientId = "wire-auth",
            AuthenticationMethod = "SOMETHING-ELSE",
            OnAuthenticate = _ =>
            {
                Interlocked.Increment(ref challenges);
                return ReadOnlyMemory<byte>.Empty;
            },
        });

        // Act
        MqttConnectAck ack = await client.ConnectAsync().WaitAsync(s_failSafe);

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
        ack.ReasonCode.ShouldBe(MqttReasonCode.BadAuthenticationMethod);
        Volatile.Read(ref challenges).ShouldBe(0);
    }

    /// <summary>
    /// Runs the host's method on MQTTnet's broker: sends <c>c:</c> and the CONNECT's data as a challenge, and
    /// accepts the client with the last word <c>ok</c> when it answers <c>r:</c> and the challenge; another method
    /// is refused with bad authentication method, another answer with not authorized.
    /// </summary>
    /// <param name="args">
    /// MQTTnet's validation of a connection whose CONNECT names an Authentication Method.
    /// </param>
    /// <returns>
    /// A task that completes when the client is accepted or refused.
    /// </returns>
    private static async Task ChallengeAsync(ValidatingConnectionEventArgs args)
    {
        if (!string.Equals(args.AuthenticationMethod, ExactTopicHandler.ChallengeMethod, StringComparison.Ordinal))
        {
            args.ReasonCode = MqttConnectReasonCode.BadAuthenticationMethod;
            return;
        }

        byte[] challenge = [.. "c:"u8, .. args.AuthenticationData ?? []];
        ExchangeEnhancedAuthenticationResult answer = await args.ExchangeEnhancedAuthenticationAsync(
            new ExchangeEnhancedAuthenticationOptions { AuthenticationData = challenge }, args.CancellationToken);
        byte[] expected = [.. "r:"u8, .. challenge];
        if (answer.AuthenticationData is { } data && data.AsSpan().SequenceEqual(expected))
        {
            args.ResponseAuthenticationData = "ok"u8.ToArray();
        }
        else
        {
            args.ReasonCode = MqttConnectReasonCode.NotAuthorized;
        }
    }

    /// <summary>
    /// An MQTTnet client's answer to the host's challenge.
    /// </summary>
    /// <param name="wrong">
    /// Whether to answer with something the host does not accept.
    /// </param>
    private sealed class Responder(bool wrong) : IMqttEnhancedAuthenticationHandler
    {
        /// <summary>
        /// Gets the challenges received, as text, oldest first.
        /// </summary>
        public List<string> Challenges { get; } = [];

        /// <summary>
        /// Answers a challenge with <c>r:</c> and the challenge, or with <c>wrong</c>.
        /// </summary>
        /// <param name="eventArgs">
        /// The AUTH packet the server sent.
        /// </param>
        /// <returns>
        /// A task that completes when the answer is sent.
        /// </returns>
        public Task HandleEnhancedAuthenticationAsync(MqttEnhancedAuthenticationEventArgs eventArgs)
        {
            byte[] challenge = eventArgs.AuthenticationData ?? [];
            lock (Challenges)
            {
                Challenges.Add(Encoding.UTF8.GetString(challenge));
            }

            SendMqttEnhancedAuthenticationDataOptions answer = new()
            {
                Data = wrong ? "wrong"u8.ToArray() : [.. "r:"u8, .. challenge],
            };
            return eventArgs.SendAsync(answer, eventArgs.CancellationToken);
        }
    }
}
