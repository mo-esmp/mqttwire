using System.Globalization;
using System.Text;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Proves MqttWire's server, through the test host, against MQTTnet's client over a real WebSocket on loopback.
/// </summary>
public sealed class ServerInteropTests
{
    /// <summary>
    /// The fail-safe wait for something that is expected to happen; a passing test never waits this long.
    /// </summary>
    private static readonly TimeSpan s_failSafe = ServerHost.FailSafe;

    /// <summary>
    /// Proves a message an MQTTnet client publishes reaches another MQTTnet client subscribed to its topic once, at
    /// the QoS of both.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the subscription and of the publish.
    /// </param>
    [Theory]
    [InlineData(MqttQualityOfServiceLevel.AtMostOnce)]
    [InlineData(MqttQualityOfServiceLevel.AtLeastOnce)]
    [InlineData(MqttQualityOfServiceLevel.ExactlyOnce)]
    public async Task Publish_FromMqttNetClient_ReachesASubscriberAtThatQoS(MqttQualityOfServiceLevel qos)
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<MqttQualityOfServiceLevel> inbox = new();
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddAsync(inbox, args));
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("t/1").WithQualityOfServiceLevel(qos).Build()).WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");

        // Act
        MqttClientPublishResult published = await publisher.PublishAsync(Message("t/1", "hi", qos)).WaitAsync(s_failSafe);
        Received<MqttQualityOfServiceLevel> first = await inbox.NextAsync();
        await publisher.PublishAsync(Message("t/1", "marker", qos)).WaitAsync(s_failSafe);
        Received<MqttQualityOfServiceLevel> next = await inbox.NextAsync();

        // Assert
        published.IsSuccess.ShouldBeTrue();
        first.ShouldBe(new Received<MqttQualityOfServiceLevel>("t/1", "hi", qos));
        next.Payload.ShouldBe("marker");
    }

    /// <summary>
    /// Proves a message an MQTTnet client publishes with the retain flag is kept, and that an MQTTnet client that
    /// subscribes afterwards is sent it with the retain flag, at each QoS: MQTTnet takes a retained message that the
    /// server sends from inside the subscribe, before the SUBACK (MQTT 5, 3.8.4).
    /// </summary>
    /// <param name="qos">
    /// The QoS of the publish and of the subscription.
    /// </param>
    [Theory]
    [InlineData(MqttQualityOfServiceLevel.AtMostOnce)]
    [InlineData(MqttQualityOfServiceLevel.AtLeastOnce)]
    [InlineData(MqttQualityOfServiceLevel.ExactlyOnce)]
    public async Task Publish_RetainedFromMqttNetClient_IsSentToALaterSubscriberWithTheRetainFlag(
        MqttQualityOfServiceLevel qos)
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<bool> inbox = new();
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await PublishAndWaitAsync(publisher, Message("r/1", "state", qos, retain: true));
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddWithRetainAsync(inbox, args));

        // Act
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("r/1").WithQualityOfServiceLevel(qos).Build())
            .WaitAsync(s_failSafe);
        Received<bool> retained = await inbox.NextAsync();
        await publisher.PublishAsync(Message("r/1", "marker", qos)).WaitAsync(s_failSafe);
        Received<bool> next = await inbox.NextAsync();

        // Assert: the retained message first, with the flag; the publish after it without.
        retained.ShouldBe(new Received<bool>("r/1", "state", true));
        next.ShouldBe(new Received<bool>("r/1", "marker", false));
    }

    /// <summary>
    /// Proves a retained message an MQTTnet client published with a Message Expiry Interval is sent to a later
    /// MQTTnet subscriber with that property, which MQTTnet reads: what is left of the 60 seconds, so at least 1 and
    /// at most 60.
    /// </summary>
    [Fact]
    public async Task Publish_RetainedWithAMessageExpiryInterval_IsSentWithWhatIsLeftOfIt()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        TaskCompletionSource<MqttApplicationMessage> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        MqttApplicationMessage message = new MqttApplicationMessageBuilder()
            .WithTopic("r/expiry")
            .WithPayload(Encoding.UTF8.GetBytes("state"))
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag()
            .WithMessageExpiryInterval(60)
            .Build();
        await PublishAndWaitAsync(publisher, message);
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args =>
        {
            received.TrySetResult(args.ApplicationMessage);
            return Task.CompletedTask;
        });

        // Act
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("r/expiry")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        MqttApplicationMessage retained = await received.Task.WaitAsync(s_failSafe);

        // Assert
        Encoding.UTF8.GetString(retained.Payload).ShouldBe("state");
        retained.Retain.ShouldBeTrue();
        retained.MessageExpiryInterval.ShouldBeInRange(1u, 60u);
    }

    /// <summary>
    /// Proves the properties of a publish from an MQTTnet client reach an MQTTnet subscriber through the server and
    /// the router unaltered, the user properties in order, and its Message Expiry Interval counted down.
    /// </summary>
    [Fact]
    public async Task Publish_FromMqttNetClientWithProperties_ArrivesWithThemUnaltered()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        TaskCompletionSource<MqttApplicationMessage> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args =>
        {
            received.TrySetResult(args.ApplicationMessage);
            return Task.CompletedTask;
        });
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("p/1")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        MqttApplicationMessage message = ReceivedProperties.WithSent(new MqttApplicationMessageBuilder()
                .WithTopic("p/1")
                .WithPayload("hi"u8.ToArray())
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithMessageExpiryInterval(60))
            .Build();

        // Act
        await PublishAndWaitAsync(publisher, message);
        MqttApplicationMessage arrived = await received.Task.WaitAsync(s_failSafe);

        // Assert
        Encoding.UTF8.GetString(arrived.Payload).ShouldBe("hi");
        ReceivedProperties.From(arrived).ShouldBe(ReceivedProperties.Sent);
        arrived.MessageExpiryInterval.ShouldBeInRange(1u, 60u);
    }

    /// <summary>
    /// Proves a retained message an MQTTnet client published with properties is sent to a later MQTTnet subscriber
    /// with them, unaltered.
    /// </summary>
    [Fact]
    public async Task Publish_RetainedWithProperties_IsSentToALaterSubscriberWithThem()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        TaskCompletionSource<MqttApplicationMessage> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await PublishAndWaitAsync(publisher, ReceivedProperties.WithSent(new MqttApplicationMessageBuilder()
                .WithTopic("r/props")
                .WithPayload("state"u8.ToArray())
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithRetainFlag())
            .Build());
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args =>
        {
            received.TrySetResult(args.ApplicationMessage);
            return Task.CompletedTask;
        });

        // Act
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("r/props")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        MqttApplicationMessage retained = await received.Task.WaitAsync(s_failSafe);

        // Assert
        retained.Retain.ShouldBeTrue();
        ReceivedProperties.From(retained).ShouldBe(ReceivedProperties.Sent);
    }

    /// <summary>
    /// Proves the subscription options of an MQTTnet client are honoured: with Retain Handling 2 it is sent no
    /// retained message, and with Retain As Published a publish that has the retain flag reaches it with the flag.
    /// </summary>
    [Fact]
    public async Task Subscribe_MqttNetClientWithRetainOptions_GetsWhatTheOptionsSay()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<bool> inbox = new();
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await PublishAndWaitAsync(publisher,
            Message("r/2", "state", MqttQualityOfServiceLevel.AtLeastOnce, retain: true));
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddWithRetainAsync(inbox, args));

        // Act
        // MQTTnet's enum of that name, not MqttWire's, which this namespace would otherwise find first.
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("r/2")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainHandling(MQTTnet.Protocol.MqttRetainHandling.DoNotSendOnSubscribe)
            .WithRetainAsPublished()
            .Build()).WaitAsync(s_failSafe);
        await publisher.PublishAsync(Message("r/2", "newer", MqttQualityOfServiceLevel.AtLeastOnce, retain: true))
            .WaitAsync(s_failSafe);
        Received<bool> first = await inbox.NextAsync();

        // Assert: nothing from the store came before the publish, and the publish kept its flag.
        first.ShouldBe(new Received<bool>("r/2", "newer", true));
    }

    /// <summary>
    /// Proves a retained publish with an empty payload from an MQTTnet client removes the topic's retained message:
    /// a client that subscribes afterwards is sent nothing until the next publish.
    /// </summary>
    [Fact]
    public async Task Publish_EmptyRetainedFromMqttNetClient_RemovesTheRetainedMessage()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<bool> inbox = new();
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await PublishAndWaitAsync(publisher,
            Message("r/3", "state", MqttQualityOfServiceLevel.AtLeastOnce, retain: true));
        await PublishAndWaitAsync(publisher,
            Message("r/3", string.Empty, MqttQualityOfServiceLevel.AtLeastOnce, retain: true));
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddWithRetainAsync(inbox, args));

        // Act
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("r/3")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);
        await publisher.PublishAsync(Message("r/3", "marker", MqttQualityOfServiceLevel.AtLeastOnce)).WaitAsync(s_failSafe);
        Received<bool> first = await inbox.NextAsync();

        // Assert
        first.ShouldBe(new Received<bool>("r/3", "marker", false));
    }

    /// <summary>
    /// Proves No Local for an MQTTnet client: a client that subscribed with it does not get its own publish back,
    /// while a subscriber that did not ask gets it, and the first client still gets what another client publishes.
    /// </summary>
    [Fact]
    public async Task Publish_FromMqttNetClientThatAskedForNoLocal_IsNotSentBackToIt()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<bool> own = new();
        Inbox<bool> others = new();
        IMqttClient noLocal = await host.ConnectMqttNetClientAsync("net-nl", args => AddWithRetainAsync(own, args));
        IMqttClient other = await host.ConnectMqttNetClientAsync("net-other", args => AddWithRetainAsync(others, args));
        await noLocal.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("n/1")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).WithNoLocal().Build()).WaitAsync(s_failSafe);
        await other.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("n/1")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()).WaitAsync(s_failSafe);

        // Act
        await noLocal.PublishAsync(Message("n/1", "mine", MqttQualityOfServiceLevel.AtLeastOnce)).WaitAsync(s_failSafe);
        await other.PublishAsync(Message("n/1", "theirs", MqttQualityOfServiceLevel.AtLeastOnce)).WaitAsync(s_failSafe);
        Received<bool> firstOfNoLocal = await own.NextAsync();
        Received<bool> firstOfOther = await others.NextAsync();
        Received<bool> secondOfOther = await others.NextAsync();

        // Assert
        firstOfNoLocal.ShouldBe(new Received<bool>("n/1", "theirs", false));
        firstOfOther.Payload.ShouldBe("mine");
        secondOfOther.Payload.ShouldBe("theirs");
    }

    /// <summary>
    /// Proves the server answers an MQTTnet client's subscription with the QoS it asked for, as the test host grants.
    /// </summary>
    /// <param name="qos">
    /// The QoS asked for.
    /// </param>
    [Theory]
    [InlineData(MqttQualityOfServiceLevel.AtMostOnce)]
    [InlineData(MqttQualityOfServiceLevel.AtLeastOnce)]
    [InlineData(MqttQualityOfServiceLevel.ExactlyOnce)]
    public async Task Subscribe_MqttNetClient_IsGrantedTheQoSItAskedFor(MqttQualityOfServiceLevel qos)
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient client = await host.ConnectMqttNetClientAsync("net-1");

        // Act
        MqttClientSubscribeResult result = await client.SubscribeAsync(
            new MqttTopicFilterBuilder().WithTopic("t/1").WithQualityOfServiceLevel(qos).Build()).WaitAsync(s_failSafe);

        // Assert
        result.Items.Count.ShouldBe(1);
        ((int)result.Items.First().ResultCode).ShouldBe((int)qos);
    }

    /// <summary>
    /// Proves an MQTTnet client reads the CONNACK the design announces: receive maximum 256, no maximum QoS (so QoS 2),
    /// no subscription identifiers, and no server keep-alive for a client that asked for 15 seconds.
    /// </summary>
    [Fact]
    public async Task Connect_MqttNetClient_SeesTheConnAckProperties()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient client = host.CreateMqttNetClient();
        MqttClientOptions options = host.CreateMqttNetOptions("net-1").WithKeepAlivePeriod(TimeSpan.FromSeconds(15)).Build();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(options).WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.Success);
        result.IsSessionPresent.ShouldBeFalse();
        result.ReceiveMaximum.ShouldBe((ushort)256);
        result.MaximumQoS.ShouldBe(MqttQualityOfServiceLevel.ExactlyOnce);
        result.SubscriptionIdentifiersAvailable.ShouldBeFalse();
        result.ServerKeepAlive.ShouldBe((ushort)0);
    }

    /// <summary>
    /// Proves an MQTTnet client reads Subscription Identifiers Available 1 in the CONNACK of a server whose option is
    /// on.
    /// </summary>
    [Fact]
    public async Task Connect_SubscriptionIdentifiersOn_MqttNetClientSeesThemAvailable()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.SubscriptionIdentifiers = true);
        IMqttClient client = host.CreateMqttNetClient();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(host.CreateMqttNetOptions("net-1").Build())
            .WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.Success);
        result.SubscriptionIdentifiersAvailable.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an MQTTnet client that subscribes with a Subscription Identifier is sent it with the topic's retained
    /// message and with a publish that follows, at each length of the identifier's encoding, while a client that
    /// subscribed to the same topic without one is sent none.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    [Theory]
    [InlineData(7u)]
    [InlineData(128u)]
    [InlineData(268_435_455u)]
    public async Task Subscribe_MqttNetClientWithAnIdentifier_GetsItWithTheRetainedMessageAndWithAPublish(
        uint identifier)
    {
        // Arrange: the QoS field of the inboxes carries the identifiers of the message.
        await using ServerHost host = await ServerHost.StartAsync(static options => options.SubscriptionIdentifiers = true);
        Inbox<string> identified = new();
        Inbox<string> plain = new();
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        await PublishAndWaitAsync(publisher,
            Message("si/1", "state", MqttQualityOfServiceLevel.AtLeastOnce, retain: true));
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub",
            args => AddWithIdentifiersAsync(identified, args));
        IMqttClient other = await host.ConnectMqttNetClientAsync("net-plain", args => AddWithIdentifiersAsync(plain, args));

        // Act
        MqttClientSubscribeResult subscribed = await subscriber.SubscribeAsync(new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter(static filter => filter.WithTopic("si/1").WithAtLeastOnceQoS())
            .WithSubscriptionIdentifier(identifier)
            .Build()).WaitAsync(s_failSafe);
        await other.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("si/1").WithAtLeastOnceQoS().Build())
            .WaitAsync(s_failSafe);
        await publisher.PublishAsync(Message("si/1", "marker", MqttQualityOfServiceLevel.AtLeastOnce))
            .WaitAsync(s_failSafe);

        // Assert: the retained message first, then the publish, both with the identifier; the other client gets none.
        string expected = identifier.ToString(CultureInfo.InvariantCulture);
        subscribed.Items.Single().ResultCode.ShouldBe(MqttClientSubscribeResultCode.GrantedQoS1);
        (await identified.NextAsync()).ShouldBe(new Received<string>("si/1", "state", expected));
        (await identified.NextAsync()).ShouldBe(new Received<string>("si/1", "marker", expected));
        (await plain.NextAsync()).ShouldBe(new Received<string>("si/1", "state", string.Empty));
        (await plain.NextAsync()).ShouldBe(new Received<string>("si/1", "marker", string.Empty));
    }

    /// <summary>
    /// Proves that an MQTTnet client that subscribes again to a topic with another Subscription Identifier is sent
    /// the new one from then on, and none after it subscribed again without one (MQTT 5, 3.8.4).
    /// </summary>
    [Fact]
    public async Task Subscribe_MqttNetClientAgainWithAnotherIdentifier_ReplacesAndClearsIt()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.SubscriptionIdentifiers = true);
        Inbox<string> inbox = new();
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddWithIdentifiersAsync(inbox, args));

        // Act
        foreach ((uint identifier, string payload) in ((uint, string)[])[(7, "first"), (9, "second"), (0, "third")])
        {
            MqttClientSubscribeOptionsBuilder subscribe = new MqttClientSubscribeOptionsBuilder()
                .WithTopicFilter(static filter => filter.WithTopic("si/2").WithAtLeastOnceQoS());
            if (identifier != 0)
            {
                subscribe = subscribe.WithSubscriptionIdentifier(identifier);
            }

            await subscriber.SubscribeAsync(subscribe.Build()).WaitAsync(s_failSafe);
            await publisher.PublishAsync(Message("si/2", payload, MqttQualityOfServiceLevel.AtLeastOnce))
                .WaitAsync(s_failSafe);
        }

        // Assert
        (await inbox.NextAsync()).ShouldBe(new Received<string>("si/2", "first", "7"));
        (await inbox.NextAsync()).ShouldBe(new Received<string>("si/2", "second", "9"));
        (await inbox.NextAsync()).ShouldBe(new Received<string>("si/2", "third", string.Empty));
    }

    /// <summary>
    /// Proves that each member of a group of shared subscribers, MQTTnet clients that subscribed with identifiers of
    /// their own, is sent its own identifier with the messages it takes, and that a client that is a member of the
    /// group and a plain subscriber of the topic gets one copy for each subscription, each with that subscription's
    /// identifier.
    /// </summary>
    [Fact]
    public async Task Publish_ToAGroupOfMqttNetClientsWithIdentifiers_EachMemberGetsItsOwn()
    {
        // Arrange: the QoS field of the inbox carries the member's client id and the identifiers of the message.
        const int messages = 6;
        await using ServerHost host = await ServerHost.StartAsync(static options => options.SubscriptionIdentifiers = true);
        Inbox<string> inbox = new();
        IMqttClient? first = null;
        foreach ((string member, uint identifier) in ((string, uint)[])[("net-member-1", 11), ("net-member-2", 12)])
        {
            IMqttClient client = await host.ConnectMqttNetClientAsync(member, args =>
            {
                inbox.Add(new Received<string>(args.ApplicationMessage.Topic,
                    Encoding.UTF8.GetString(args.ApplicationMessage.Payload),
                    $"{member}:{ReceivedIdentifiers.From(args.ApplicationMessage)}"));
                return Task.CompletedTask;
            });
            await client.SubscribeAsync(new MqttClientSubscribeOptionsBuilder()
                .WithTopicFilter(static filter => filter.WithTopic("$share/workers/si/3").WithAtLeastOnceQoS())
                .WithSubscriptionIdentifier(identifier)
                .Build()).WaitAsync(s_failSafe);
            first ??= client;
        }

        await first.ShouldNotBeNull().SubscribeAsync(new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter(static filter => filter.WithTopic("si/3").WithAtLeastOnceQoS())
            .WithSubscriptionIdentifier(21)
            .Build()).WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");

        // Act
        for (int i = 0; i < messages; i++)
        {
            await publisher.PublishAsync(Message("si/3", $"m{i}", MqttQualityOfServiceLevel.AtLeastOnce))
                .WaitAsync(s_failSafe);
        }

        List<Received<string>> received = [];
        for (int i = 0; i < 2 * messages; i++)
        {
            received.Add(await inbox.NextAsync());
        }

        // Assert: every message once to the plain subscription, with 21, and once to the group, with the member's.
        string[] expected = [.. Enumerable.Range(0, messages).Select(static i => $"m{i}")];
        received.Where(static message => message.QoS == "net-member-1:21").Select(static message => message.Payload)
            .ShouldBe(expected);
        Received<string>[] toGroup = [.. received.Where(static message => message.QoS != "net-member-1:21")];
        toGroup.Select(static message => message.Payload).Order(StringComparer.Ordinal).ShouldBe(expected);
        toGroup.Count(static message => message.QoS == "net-member-1:11").ShouldBe(messages / 2);
        toGroup.Count(static message => message.QoS == "net-member-2:12").ShouldBe(messages / 2);
    }

    /// <summary>
    /// Proves the test host's refusal of the user name <c>refuse-me</c> reaches an MQTTnet client as a refused connect
    /// with "bad user name or password".
    /// </summary>
    [Fact]
    public async Task Connect_RefusedUserName_MqttNetClientSeesBadUserNameOrPassword()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient client = host.CreateMqttNetClient();
        MqttClientOptions options = host.CreateMqttNetOptions("net-1").WithCredentials("refuse-me", "secret").Build();

        // Act
        MqttClientConnectResult result = await client.ConnectAsync(options).WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.BadUserNameOrPassword);
        client.IsConnected.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that an MQTTnet client that connects while the server holds <c>MaxConnections</c> connections sees a
    /// refused connect with "quota exceeded" and the limit's reason string, and that the connected client stays.
    /// </summary>
    [Fact]
    public async Task Connect_ServerAtMaxConnections_MqttNetClientSeesQuotaExceeded()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync(static options => options.MaxConnections = 1);
        IMqttClient first = await host.ConnectMqttNetClientAsync("net-1");
        IMqttClient second = host.CreateMqttNetClient();
        MqttClientOptions options = host.CreateMqttNetOptions("net-2").Build();

        // Act
        MqttClientConnectResult result = await second.ConnectAsync(options).WaitAsync(s_failSafe);

        // Assert
        result.ResultCode.ShouldBe(MqttClientConnectResultCode.QuotaExceeded);
        result.ReasonString.ShouldBe("The server has reached its connection limit.");
        second.IsConnected.ShouldBeFalse();
        first.IsConnected.ShouldBeTrue();
        host.Server.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves a second MQTTnet client with the client id of a connected one takes over: the first is disconnected with
    /// "session taken over" and the second stays connected.
    /// </summary>
    [Fact]
    public async Task Connect_SameClientIdTwice_TheFirstIsDisconnectedWithSessionTakenOver()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient first = await host.ConnectMqttNetClientAsync("same");
        TaskCompletionSource<MqttClientDisconnectedEventArgs> disconnected = new(TaskCreationOptions.RunContinuationsAsynchronously);
        first.DisconnectedAsync += args =>
        {
            disconnected.TrySetResult(args);
            return Task.CompletedTask;
        };

        // Act
        IMqttClient second = await host.ConnectMqttNetClientAsync("same");
        MqttClientDisconnectedEventArgs args = await disconnected.Task.WaitAsync(s_failSafe);

        // Assert
        args.Reason.ShouldBe(MqttClientDisconnectReason.SessionTakenOver);
        second.IsConnected.ShouldBeTrue();
        (await second.TryPingAsync().WaitAsync(s_failSafe)).ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 1 publish of 70,000 bytes, over the default limit of 65,536 and in the band the server skips, is
    /// answered with a PUBACK carrying "quota exceeded", and the connection stays open for the next publish.
    /// </summary>
    [Fact]
    public async Task Publish_OverMaxPublishPayloadBytes_IsRefusedWithQuotaExceeded()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        IMqttClient client = await host.ConnectMqttNetClientAsync("net-1");
        MqttApplicationMessage tooLarge = new MqttApplicationMessageBuilder()
            .WithTopic("t/1")
            .WithPayload(new byte[70_000])
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        // Act
        MqttClientPublishResult refused = await client.PublishAsync(tooLarge).WaitAsync(s_failSafe);
        MqttClientPublishResult next = await client.PublishAsync(Message("t/1", "small", MqttQualityOfServiceLevel.AtLeastOnce)).WaitAsync(s_failSafe);

        // Assert
        refused.ReasonCode.ShouldBe(MqttClientPublishReasonCode.QuotaExceeded);
        refused.ReasonString.ShouldBe("The message is too large.");
        next.ReasonCode.ShouldBe(MqttClientPublishReasonCode.Success);
        client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves 200 QoS 2 publishes started back to back, within the server's receive maximum, each complete and each
    /// reach a QoS 2 subscriber exactly once: the marker published after them is the next message after the 200. The
    /// subscriber announces a receive maximum of 10, so the server may have only ten deliveries without PUBCOMP towards
    /// it at a time: the 200 get through only if every exchange towards the subscriber (PUBLISH, PUBREC, PUBREL,
    /// PUBCOMP) completes and frees its place in the window.
    /// </summary>
    [Fact]
    public async Task Publish_TwoHundredQoS2InARow_AllArriveOnce()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<MqttQualityOfServiceLevel> inbox = new();
        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddAsync(inbox, args),
            options => options.WithReceiveMaximum(10));
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("t/1").WithExactlyOnceQoS().Build()).WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");

        // Act
        Task<MqttClientPublishResult>[] publishes = new Task<MqttClientPublishResult>[200];
        for (int i = 0; i < publishes.Length; i++)
        {
            publishes[i] = publisher.PublishAsync(Message("t/1", i.ToString(System.Globalization.CultureInfo.InvariantCulture), MqttQualityOfServiceLevel.ExactlyOnce));
        }

        MqttClientPublishResult[] results = await Task.WhenAll(publishes).WaitAsync(s_failSafe);
        HashSet<string> payloads = [];
        for (int i = 0; i < publishes.Length; i++)
        {
            payloads.Add((await inbox.NextAsync()).Payload);
        }

        await publisher.PublishAsync(Message("t/1", "marker", MqttQualityOfServiceLevel.ExactlyOnce)).WaitAsync(s_failSafe);
        Received<MqttQualityOfServiceLevel> next = await inbox.NextAsync();

        // Assert
        results.ShouldAllBe(result => result.ReasonCode == MqttClientPublishReasonCode.Success);
        payloads.Count.ShouldBe(200);
        next.Payload.ShouldBe("marker");
    }

    /// <summary>
    /// Proves that the members of a group of shared subscribers, MQTTnet clients, share the messages of a topic: of
    /// twenty messages each member gets ten, in turn, every message reaches exactly one member, and a plain
    /// subscriber of the topic gets all twenty. The marker published last is the next message the group gets, so no
    /// message was sent to the group twice before it.
    /// </summary>
    [Fact]
    public async Task Publish_ToAGroupOfMqttNetClients_EachMessageReachesOneMemberAndThePlainSubscriber()
    {
        // Arrange: the QoS field of the group's inbox carries the client id of the member that got the message.
        const int messages = 20;
        await using ServerHost host = await ServerHost.StartAsync();
        Inbox<string> group = new();
        Inbox<MqttQualityOfServiceLevel> plain = new();
        foreach (string member in (string[])["net-member-1", "net-member-2"])
        {
            IMqttClient client = await host.ConnectMqttNetClientAsync(member, args =>
            {
                group.Add(new Received<string>(args.ApplicationMessage.Topic,
                    Encoding.UTF8.GetString(args.ApplicationMessage.Payload), member));
                return Task.CompletedTask;
            });
            MqttClientSubscribeResult subscribed = await client.SubscribeAsync(new MqttTopicFilterBuilder()
                .WithTopic("$share/workers/t/1").WithAtLeastOnceQoS().Build()).WaitAsync(s_failSafe);
            subscribed.Items.Single().ResultCode.ShouldBe(MqttClientSubscribeResultCode.GrantedQoS1);
        }

        IMqttClient subscriber = await host.ConnectMqttNetClientAsync("net-sub", args => AddAsync(plain, args));
        await subscriber.SubscribeAsync(new MqttTopicFilterBuilder().WithTopic("t/1").WithAtLeastOnceQoS().Build())
            .WaitAsync(s_failSafe);
        IMqttClient publisher = await host.ConnectMqttNetClientAsync("net-pub");

        // Act
        for (int i = 0; i < messages; i++)
        {
            await publisher.PublishAsync(Message("t/1", $"m{i}", MqttQualityOfServiceLevel.AtLeastOnce))
                .WaitAsync(s_failSafe);
        }

        List<Received<string>> toGroup = [];
        List<string> toPlain = [];
        for (int i = 0; i < messages; i++)
        {
            toGroup.Add(await group.NextAsync());
            toPlain.Add((await plain.NextAsync()).Payload);
        }

        await publisher.PublishAsync(Message("t/1", "marker", MqttQualityOfServiceLevel.AtLeastOnce))
            .WaitAsync(s_failSafe);
        Received<string> next = await group.NextAsync();

        // Assert
        string[] expected = [.. Enumerable.Range(0, messages).Select(static i => $"m{i}")];
        toGroup.Select(static message => message.Payload).Order(StringComparer.Ordinal)
            .ShouldBe(expected.Order(StringComparer.Ordinal));
        toGroup.Count(static message => message.QoS == "net-member-1").ShouldBe(messages / 2);
        toGroup.Count(static message => message.QoS == "net-member-2").ShouldBe(messages / 2);
        toPlain.ShouldBe(expected);
        next.Payload.ShouldBe("marker");
    }

    /// <summary>
    /// Builds a message with a text payload.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload as text.
    /// </param>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <returns>
    /// The message.
    /// </returns>
    private static MqttApplicationMessage Message(string topic, string payload, MqttQualityOfServiceLevel qos) =>
        Message(topic, payload, qos, retain: false);

    /// <summary>
    /// Builds a message with or without the retain flag.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload as text; empty for the publish that removes a retained message.
    /// </param>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="retain">
    /// The retain flag.
    /// </param>
    /// <returns>
    /// The message.
    /// </returns>
    private static MqttApplicationMessage Message(string topic, string payload, MqttQualityOfServiceLevel qos,
        bool retain) =>
        new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(Encoding.UTF8.GetBytes(payload))
            .WithQualityOfServiceLevel(qos)
            .WithRetainFlag(retain)
            .Build();

    /// <summary>
    /// Publishes a message and waits until the server has handled it. At QoS 1 and 2 the publish itself waits for
    /// the server's acknowledgement, which the server sends after the host has handled the message. At QoS 0 there
    /// is none, so a QoS 1 publish to another topic follows on the same connection: the server handles one
    /// connection's packets in order, so when the second is acknowledged the first has been handled.
    /// </summary>
    /// <param name="publisher">
    /// The publishing client.
    /// </param>
    /// <param name="message">
    /// The message.
    /// </param>
    /// <returns>
    /// A task that completes when the server has handled the message.
    /// </returns>
    private static async Task PublishAndWaitAsync(IMqttClient publisher, MqttApplicationMessage message)
    {
        await publisher.PublishAsync(message).WaitAsync(s_failSafe);
        if (message.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce)
        {
            await publisher.PublishAsync(Message("sync/after", "done", MqttQualityOfServiceLevel.AtLeastOnce))
                .WaitAsync(s_failSafe);
        }
    }

    /// <summary>
    /// Adds a message an MQTTnet client received to an inbox with its retain flag in place of its QoS; the client's
    /// message event.
    /// </summary>
    /// <param name="inbox">
    /// The inbox.
    /// </param>
    /// <param name="args">
    /// The event's arguments.
    /// </param>
    /// <returns>
    /// A completed task.
    /// </returns>
    private static Task AddWithRetainAsync(Inbox<bool> inbox, MqttApplicationMessageReceivedEventArgs args)
    {
        MqttApplicationMessage message = args.ApplicationMessage;
        inbox.Add(new Received<bool>(message.Topic, Encoding.UTF8.GetString(message.Payload), message.Retain));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Adds a message an MQTTnet client received to an inbox with its Subscription Identifiers in place of its QoS;
    /// the client's message event.
    /// </summary>
    /// <param name="inbox">
    /// The inbox.
    /// </param>
    /// <param name="args">
    /// The event's arguments.
    /// </param>
    /// <returns>
    /// A completed task.
    /// </returns>
    private static Task AddWithIdentifiersAsync(Inbox<string> inbox, MqttApplicationMessageReceivedEventArgs args)
    {
        MqttApplicationMessage message = args.ApplicationMessage;
        inbox.Add(new Received<string>(message.Topic, Encoding.UTF8.GetString(message.Payload),
            ReceivedIdentifiers.From(message)));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Adds a message an MQTTnet client received to an inbox; the client's message event.
    /// </summary>
    /// <param name="inbox">
    /// The inbox.
    /// </param>
    /// <param name="args">
    /// The event's arguments.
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
