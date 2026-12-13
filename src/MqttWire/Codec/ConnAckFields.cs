namespace MqttWire.Codec;

/// <summary>
/// What a server writes into a CONNACK. A <see langword="null"/> field writes no property.
/// </summary>
internal readonly ref struct ConnAckFields
{
    /// <summary>
    /// The reason code.
    /// </summary>
    public MqttReasonCode ReasonCode { get; init; }

    /// <summary>
    /// The Session Present flag: <see langword="true"/> when the server resumed the session the client asked for
    /// (MQTT 5, 3.2.2.1.1); <see langword="false"/>, the default, writes 0. A refusal never claims a session.
    /// </summary>
    public bool SessionPresent { get; init; }

    /// <summary>
    /// The Session Expiry Interval property in seconds, or <see langword="null"/> to write none.
    /// </summary>
    public uint? SessionExpiryInterval { get; init; }

    /// <summary>
    /// The Receive Maximum property, or <see langword="null"/> to write none. The standard forbids 0, so the encoder
    /// refuses it.
    /// </summary>
    public ushort? ReceiveMaximum { get; init; }

    /// <summary>
    /// The Maximum QoS property, or <see langword="null"/> to write none. Only 0 and 1 can be carried, so the encoder
    /// refuses anything above 1.
    /// </summary>
    public byte? MaximumQoS { get; init; }

    /// <summary>
    /// The Subscription Identifier Available property, or <see langword="null"/> to write none.
    /// </summary>
    public bool? SubscriptionIdentifiersAvailable { get; init; }

    /// <summary>
    /// The Server Keep Alive property in seconds, or <see langword="null"/> to write none.
    /// </summary>
    public ushort? ServerKeepAlive { get; init; }

    /// <summary>
    /// The Authentication Method property as UTF-8 bytes, which ends enhanced authentication (MQTT 5, 4.12), or
    /// empty, the default, to write none. The encoder refuses bytes that are not well-formed UTF-8.
    /// </summary>
    public ReadOnlySpan<byte> AuthenticationMethod { get; init; }

    /// <summary>
    /// The Authentication Data property, or empty, the default, to write none. The standard forbids it without an
    /// Authentication Method, so the encoder refuses that.
    /// </summary>
    public ReadOnlySpan<byte> AuthenticationData { get; init; }

    /// <summary>
    /// The Reason String property, or <see langword="null"/> to write none.
    /// </summary>
    public string? ReasonString { get; init; }

    /// <summary>
    /// The user properties, written last; empty writes none.
    /// </summary>
    public ReadOnlySpan<MqttWireUserProperty> UserProperties { get; init; }
}
