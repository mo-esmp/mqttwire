namespace MqttWire.Codec;

/// <summary>
/// What the client writes into a CONNECT: protocol 5, Clean Start 1 unless a session is resumed, no Will, a Session
/// Expiry Interval when given, a Receive Maximum, when given a Maximum Packet Size and, when given, an
/// Authentication Method with its Authentication Data.
/// </summary>
internal readonly ref struct ConnectFields
{
    /// <summary>
    /// The client identifier.
    /// </summary>
    public required string ClientId { get; init; }

    /// <summary>
    /// The user name, or <see langword="null"/> to write neither the flag nor the field.
    /// </summary>
    public string? UserName { get; init; }

    /// <summary>
    /// The password, or <see langword="null"/> to write neither the flag nor the field.
    /// </summary>
    public byte[]? Password { get; init; }

    /// <summary>
    /// The keep-alive interval in seconds.
    /// </summary>
    public ushort KeepAliveSeconds { get; init; }

    /// <summary>
    /// Whether to write Clean Start 0, which asks the server to resume the session it keeps for the client id
    /// (MQTT 5, 3.1.2.4); <see langword="false"/>, the default, writes Clean Start 1.
    /// </summary>
    public bool ResumeSession { get; init; }

    /// <summary>
    /// The Session Expiry Interval property in seconds, or <see langword="null"/>, the default, to leave the property
    /// out, which the server takes as 0: the session ends with the connection (MQTT 5, 3.1.2.11.2).
    /// </summary>
    public uint? SessionExpiryInterval { get; init; }

    /// <summary>
    /// The Receive Maximum property: how many QoS 1 and 2 publications the client accepts at once. The client
    /// sends 1,024 (MQTT 5, 3.1.2.11.3). The standard forbids 0, so the encoder refuses it.
    /// </summary>
    public ushort ReceiveMaximum { get; init; }

    /// <summary>
    /// The Maximum Packet Size property: the largest packet the client accepts, in bytes, or <see langword="null"/>
    /// to leave the property out (MQTT 5, 3.1.2.11.4). The standard forbids 0, so the encoder refuses it.
    /// </summary>
    public uint? MaximumPacketSize { get; init; }

    /// <summary>
    /// The Authentication Method property as UTF-8 bytes, which starts enhanced authentication (MQTT 5, 4.12), or
    /// empty, the default, to leave the property out. The encoder refuses bytes that are not well-formed UTF-8.
    /// </summary>
    public ReadOnlySpan<byte> AuthenticationMethod { get; init; }

    /// <summary>
    /// The Authentication Data property, or empty, the default, to leave the property out. The standard forbids it
    /// without an Authentication Method, so the encoder refuses that.
    /// </summary>
    public ReadOnlySpan<byte> AuthenticationData { get; init; }
}
