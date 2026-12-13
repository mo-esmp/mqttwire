namespace MqttWire.Server;

/// <summary>
/// The options of the MQTT server. An invalid value throws
/// <see cref="Microsoft.Extensions.Options.OptionsValidationException"/> when the server is first resolved (in a
/// <c>WebApplication</c>, that is the call to <c>MapMqttWire</c>) or, at the latest, when the host starts, which then
/// does not start.
/// </summary>
public sealed class MqttWireServerOptions
{
    /// <summary>
    /// Gets or sets the highest quality of service the server accepts from clients and uses towards them.
    /// <see cref="MqttQoS.AtLeastOnce"/> or <see cref="MqttQoS.ExactlyOnce"/>; the default is
    /// <see cref="MqttQoS.ExactlyOnce"/>. A subscription granted above it, and a message sent above it, are lowered
    /// to it; a client that publishes above it is disconnected with 0x9B (QoS not supported).
    /// </summary>
    public MqttQoS MaxQoS { get; set; } = MqttQoS.ExactlyOnce;

    /// <summary>
    /// Gets or sets the largest payload of a PUBLISH packet the server accepts, in bytes. From 1 to 16,777,216; the
    /// default is 65,536. A publish with a larger payload is refused with 0x97 (quota exceeded), in the form its QoS
    /// calls for (nothing at QoS 0), without the host being called, and the connection stays open; only a PUBLISH
    /// packet of more than 16 times this limit ends the connection, with 0x95 (packet too large).
    /// </summary>
    public int MaxPublishPayloadBytes { get; set; } = 65_536;

    /// <summary>
    /// Gets or sets the most messages that may wait to be sent to one client. At least 1; the default is 1,000. A
    /// client that falls further behind is disconnected with 0x97 (quota exceeded).
    /// </summary>
    public int MaxOutgoingMessages { get; set; } = 1_000;

    /// <summary>
    /// Gets or sets the most bytes that may wait to be sent to one client. At least 65,536; the default is
    /// 1,048,576. What is counted is what the server keeps alive for the client on the way out: for every message it
    /// has taken and not yet written, the UTF-8 bytes of the topic and the bytes of the payload (for each message,
    /// also when several share one topic or one payload), and the bytes of the acknowledgements and other control
    /// packets that wait. A client that falls further behind is disconnected with 0x97 (quota exceeded). A single
    /// message whose topic and payload are together larger is never sent: <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>
    /// answers <see cref="MqttSendResult.TooLarge"/> and the connection is closed with 0x95 (packet too large).
    /// </summary>
    public int MaxOutgoingBytes { get; set; } = 1_048_576;

    /// <summary>
    /// Gets or sets the most connections the server admits at once, as <see cref="MqttWireServer.ConnectionCount"/>
    /// counts them. At least 1; the default, <see langword="null"/>, is no limit. A client that connects while the
    /// server is full is refused with CONNACK 0x97 (quota exceeded) after <see cref="IMqttWireHandler.OnConnectAsync"/>
    /// has accepted it and before <see cref="IMqttWireHandler.OnAdmit"/> is called, and gets no
    /// <see cref="IMqttWireHandler.OnClosed"/>. The limit is checked only then, so that the refusal tells an
    /// unauthenticated client nothing about which client identifiers are connected. A client whose client identifier
    /// belongs to a connection the server holds is never refused for it: it takes that connection's place, so the count
    /// does not grow. Connections that have not been admitted yet are not counted; their number is Kestrel's to bound.
    /// </summary>
    public int? MaxConnections { get; set; }

    /// <summary>
    /// Gets or sets the most bytes that may wait to be sent to all clients together: for each open connection, what
    /// <see cref="MaxOutgoingBytes"/> counts but the one message being written, so the messages and acknowledgements
    /// queued behind a write. A message written at once never waits, and is not counted. At least
    /// <see cref="MaxOutgoingBytes"/>; the default, <see langword="null"/>, is no limit. When a message, or an
    /// acknowledgement, that would wait would take the total past it, the connection that has the most bytes waiting is
    /// disconnected with 0x97 (quota exceeded), and the next, until there is room; a connection with nothing waiting is
    /// never disconnected for it. The message is then taken, unless its own connection was the one disconnected:
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> then answers
    /// <see cref="MqttSendResult.Evicted"/>. A connection stops counting when it begins to close, and what waits behind
    /// its write goes back to the pool then; only the buffer of the write in progress waits for that write to end,
    /// within the close deadline.
    /// </summary>
    public long? MaxTotalOutgoingBytes { get; set; }

    /// <summary>
    /// Gets or sets the longest the server keeps a session for a client that is away: the Session Expiry Interval
    /// a client asks for is capped to it, and the CONNACK says the interval the server uses whenever it differs from
    /// what the client asked. The default, <see cref="TimeSpan.Zero"/>, keeps no session: a client that asks for one
    /// is told 0, and every connection starts and ends empty. Whole seconds, at most 4,294,967,295, which MQTT means
    /// as "never expires" when the client asks for it too.
    /// </summary>
    /// <remarks>
    /// A session keeps the connection the host was given, so the host's subscriptions stay in force across a
    /// reconnect; the deliveries the client had not acknowledged, sent again when it comes back; and the messages
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> hands it while it is away,
    /// within <see cref="MaxOutgoingMessages"/> and <see cref="MaxOutgoingBytes"/>. An away session counts in
    /// <see cref="MaxConnections"/>; what it parks is outside <see cref="MaxTotalOutgoingBytes"/> until the client
    /// comes back.
    /// </remarks>
    public TimeSpan MaxSessionExpiryInterval { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a client may subscribe with a Subscription Identifier (MQTT 5,
    /// 3.8.2.1.2). The default, <see langword="false"/>, announces Subscription Identifiers Available 0 in the
    /// CONNACK, and a SUBSCRIBE that carries one all the same closes the connection with 0xA1 (subscription
    /// identifiers not supported) before the host is asked.
    /// </summary>
    /// <remarks>
    /// <para>
    /// With <see langword="true"/> the CONNACK announces 1, and the identifier of a SUBSCRIBE reaches
    /// <see cref="IMqttWireHandler.OnSubscribe"/> in the options of each of its filters
    /// (<see cref="MqttSubscribeOptions.SubscriptionIdentifier"/>; 0 for a SUBSCRIBE without one).
    /// </para>
    /// <para>
    /// Turning it on is the host's promise to the client: every message that is sent because of a subscription
    /// carries that subscription's identifier, the retained message sent at the subscribe included (MQTT 5, 3.3.4).
    /// The server keeps no subscription, so it cannot do that for the host. An <see cref="MqttTopicRouter"/> does: a
    /// host that hands it the options it was given needs no other code. A host that routes by itself passes the
    /// identifier to
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?, MqttMessageProperties, uint)"/>.
    /// </para>
    /// </remarks>
    public bool SubscriptionIdentifiers { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a client may authenticate with an Authentication Method, the
    /// challenge and response exchange of MQTT 5 (4.12). The default is <see langword="false"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// While it is <see langword="false"/>, a CONNECT that names an Authentication Method is refused with CONNACK
    /// 0x8C (bad authentication method) before the host is asked.
    /// </para>
    /// <para>
    /// When it is <see langword="true"/>, such a CONNECT reaches <see cref="IMqttWireHandler.OnConnectAsync"/> with
    /// <see cref="MqttConnectRequest.AuthenticationMethod"/> and <see cref="MqttConnectRequest.AuthenticationData"/>
    /// set, and the host answers each step with <see cref="MqttConnectResult.Continue"/>, an acceptance or a
    /// refusal. Turning it on is the host's promise to look at the method in every call: a CONNECT that names a
    /// method the host does not know must be refused with 0x8C, never accepted on its user name and password alone,
    /// because the client then takes itself to be authenticated by the method it named. A method that is empty or
    /// longer than 256 bytes of UTF-8 is refused with 0x8C before the host is asked. Re-authentication is not
    /// supported: an AUTH packet on a connection that has its CONNACK ends it with 0x82, whatever this says.
    /// </para>
    /// </remarks>
    public bool EnhancedAuthentication { get; set; }
}
