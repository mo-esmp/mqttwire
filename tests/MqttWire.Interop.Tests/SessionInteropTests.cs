using System.Text;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Loopback tests of sessions across a reconnect (the design of sessions, 9): MQTTnet's client resumes a session on
/// MqttWire's server, MqttWire's client resumes one on MQTTnet's broker, and on MqttWire's server.
/// </summary>
public sealed class SessionInteropTests
{
    /// <summary>
    /// How long a step may take before the test fails instead of hanging.
    /// </summary>
    private static readonly TimeSpan s_failSafe = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The Session Expiry Interval the tests ask for.
    /// </summary>
    private static readonly TimeSpan s_interval = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Proves that an MQTTnet client that connects again with Clean Start 0 is told Session Present 1, keeps its
    /// subscription, and gets the message published to it while it was away.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Resume_MqttNetClientOnMqttWireServer_GetsWhatWasSentWhileAway()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1));
        Inbox<MqttQualityOfServiceLevel> inbox = new();
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddAsync(inbox, args), WithSession);
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("s/1")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        await subscriber.DisconnectAsync().WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await publisher.PublishAsync(new MqttApplicationMessageBuilder().WithTopic("s/1").WithPayload("while away")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);

        // Act
        IMqttClient resumed = host.CreateMqttNetClient();
        resumed.ApplicationMessageReceivedAsync += args => AddAsync(inbox, args);
        MqttClientOptionsBuilder options = host.CreateMqttNetOptions("net-sub");
        WithSession(options);
        MqttClientConnectResult result = await resumed.ConnectAsync(options.Build()).WaitAsync(s_failSafe);
        Received<MqttQualityOfServiceLevel> received = await inbox.NextAsync();

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.Success);
        result.IsSessionPresent.ShouldBeTrue();
        received.ShouldBe(new Received<MqttQualityOfServiceLevel>("s/1", "while away", MqttQualityOfServiceLevel.AtLeastOnce));
    }

    /// <summary>
    /// Proves that an MQTTnet client that connects again with Clean Start 1 is told Session Present 0 and starts
    /// without the subscription it had.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Connect_MqttNetClientCleanStartOnMqttWireServer_StartsEmpty()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1));
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", configure: WithSession);
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("s/1").Build()).WaitAsync(s_failSafe);
        await subscriber.DisconnectAsync().WaitAsync(s_failSafe);

        // Act
        IMqttClient fresh = host.CreateMqttNetClient();
        MqttClientConnectResult result = await fresh
            .ConnectAsync(host.CreateMqttNetOptions("net-sub").WithCleanStart(true).Build()).WaitAsync(s_failSafe);

        // Assert
        result.IsSessionPresent.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that MqttWire's client resumes a session on MQTTnet's broker: the second connection is told Session
    /// Present 1, and gets the message published to its subscription while it was away.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Resume_MqttWireClientOnMqttNetBroker_GetsWhatWasSentWhileAway()
    {
        // Arrange
        await using MqttNetBroker broker = await MqttNetBroker.StartAsync(persistentSessions: true);
        MqttClientSession session = new(s_interval);
        Inbox<MqttQoS> inbox = new();
        await using (MqttWireClient first = CreateClient(broker.WebSocketUri, session, inbox))
        {
            (await first.ConnectAsync().WaitAsync(s_failSafe)).SessionPresent.ShouldBeFalse();
            (await first.SubscribeAsync("s/1", MqttQoS.AtLeastOnce).AsTask().WaitAsync(s_failSafe)).IsSuccess.ShouldBeTrue();
        }

        IMqttClient publisher = await broker.CreateClientAsync("net-pub");
        await publisher.PublishAsync(new MqttApplicationMessageBuilder().WithTopic("s/1").WithPayload("while away")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        await using MqttWireClient second = CreateClient(broker.WebSocketUri, session, inbox);

        // Act
        MqttConnectAck ack = await second.ConnectAsync().WaitAsync(s_failSafe);
        Received<MqttQoS> received = await inbox.NextAsync();

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.SessionPresent.ShouldBeTrue();
        received.ShouldBe(new Received<MqttQoS>("s/1", "while away", MqttQoS.AtLeastOnce));
    }

    /// <summary>
    /// Proves that MqttWire's client resumes a session on MqttWire's server: Session Present 1, the server's interval,
    /// and the message published while it was away.
    /// </summary>
    /// <returns>
    /// A task that completes with the test.
    /// </returns>
    [Fact]
    public async Task Resume_MqttWireClientOnMqttWireServer_GetsWhatWasSentWhileAway()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(options => options.MaxSessionExpiryInterval = TimeSpan.FromHours(1));
        MqttClientSession session = new(s_interval);
        Inbox<MqttQoS> inbox = new();
        await using (MqttWireClient first = CreateClient(host.WebSocketUri, session, inbox))
        {
            await first.ConnectAsync().WaitAsync(s_failSafe);
            (await first.SubscribeAsync("s/1", MqttQoS.ExactlyOnce).AsTask().WaitAsync(s_failSafe)).IsSuccess.ShouldBeTrue();
        }

        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await publisher.PublishAsync(new MqttApplicationMessageBuilder().WithTopic("s/1").WithPayload("while away")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.ExactlyOnce).Build()).WaitAsync(s_failSafe);
        await using MqttWireClient second = CreateClient(host.WebSocketUri, session, inbox);

        // Act
        MqttConnectAck ack = await second.ConnectAsync().WaitAsync(s_failSafe);
        Received<MqttQoS> received = await inbox.NextAsync();

        // Assert
        ack.SessionPresent.ShouldBeTrue();
        session.GrantedExpiryInterval.ShouldBe(s_interval);
        received.ShouldBe(new Received<MqttQoS>("s/1", "while away", MqttQoS.ExactlyOnce));
    }

    /// <summary>
    /// Asks an MQTTnet client's connection for a session: Clean Start 0 and a Session Expiry Interval of a minute.
    /// </summary>
    /// <param name="options">
    /// The client's options.
    /// </param>
    private static void WithSession(MqttClientOptionsBuilder options) =>
        options.WithCleanStart(false).WithSessionExpiryInterval(60);

    /// <summary>
    /// Creates an MqttWire client with a session that puts what it receives in an inbox.
    /// </summary>
    /// <param name="uri">
    /// The server's WebSocket URI.
    /// </param>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <param name="inbox">
    /// The inbox.
    /// </param>
    /// <returns>
    /// The client, not connected.
    /// </returns>
    private static MqttWireClient CreateClient(Uri uri, MqttClientSession session, Inbox<MqttQoS> inbox) =>
        new(new MqttWireClientOptions
        {
            Uri = uri,
            ClientId = "wire-sub",
            Session = session,
            OnMessage = (in MqttPublish message) =>
                inbox.Add(new Received<MqttQoS>(message.GetTopic(), Encoding.UTF8.GetString(message.Payload), message.QoS)),
        });

    /// <summary>
    /// Puts a message an MQTTnet client received in an inbox.
    /// </summary>
    /// <param name="inbox">
    /// The inbox.
    /// </param>
    /// <param name="args">
    /// The message.
    /// </param>
    /// <returns>
    /// A completed task.
    /// </returns>
    private static Task AddAsync(Inbox<MqttQualityOfServiceLevel> inbox, MqttApplicationMessageReceivedEventArgs args)
    {
        MqttApplicationMessage message = args.ApplicationMessage;
        inbox.Add(new Received<MqttQualityOfServiceLevel>(message.Topic, Encoding.UTF8.GetString(message.Payload),
            message.QualityOfServiceLevel));
        return Task.CompletedTask;
    }
}
