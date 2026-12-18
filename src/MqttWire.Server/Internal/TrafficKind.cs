namespace MqttWire.Server.Internal;

/// <summary>
/// What a count of <see cref="TrafficCells"/> is of: its place in a cell (the design of metrics, 7.2).
/// </summary>
internal enum TrafficKind
{
    /// <summary>
    /// PUBLISH packets received: decoded, or skipped for their size.
    /// </summary>
    ReceivedMessages = 0,

    /// <summary>
    /// Bytes of MQTT read from the link.
    /// </summary>
    ReceivedBytes = 1,

    /// <summary>
    /// PUBLISH packets handed to the link, once however many pieces.
    /// </summary>
    SentMessages = 2,

    /// <summary>
    /// Bytes of MQTT handed to the link.
    /// </summary>
    SentBytes = 3,
}
