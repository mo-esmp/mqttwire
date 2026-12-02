namespace MqttWire.Server.Internal;

/// <summary>
/// The retained message of one topic in an <see cref="MqttTopicRouter"/>. It never changes: a new message for the
/// topic is a new object that replaces this one in the router's table, so a reader that holds one holds a whole
/// message, the old one or the new one.
/// </summary>
/// <param name="topic">
/// The topic, encoded once. A message that replaces another keeps the topic of the one it replaces, which is the key
/// of the router's table.
/// </param>
/// <param name="payload">
/// The payload: a copy the router made, which nothing changes.
/// </param>
/// <param name="qos">
/// The QoS the message was published with.
/// </param>
/// <param name="lifetime">
/// The lifetime the message was stored with, or <see langword="null"/> for a message that does not expire.
/// </param>
/// <param name="expiresAt">
/// The timestamp of the router's clock at which <paramref name="lifetime"/> has passed, or <see cref="Never"/> for a
/// message that does not expire.
/// </param>
internal sealed class RetainedMessage(MqttTopic topic, byte[] payload, MqttQoS qos, TimeSpan? lifetime, long expiresAt)
{
    /// <summary>
    /// The <see cref="ExpiresAt"/> of a message that does not expire: later than any timestamp.
    /// </summary>
    public const long Never = long.MaxValue;

    /// <summary>
    /// Gets the topic of the message.
    /// </summary>
    public MqttTopic Topic { get; } = topic;

    /// <summary>
    /// Gets the payload, which is never changed.
    /// </summary>
    public byte[] Payload { get; } = payload;

    /// <summary>
    /// Gets the QoS the message was published with.
    /// </summary>
    public MqttQoS QoS { get; } = qos;

    /// <summary>
    /// Gets the lifetime the message was stored with, or <see langword="null"/> for a message that does not expire.
    /// </summary>
    public TimeSpan? Lifetime { get; } = lifetime;

    /// <summary>
    /// Gets the timestamp of the router's clock at which the message's lifetime has passed, or <see cref="Never"/>.
    /// </summary>
    public long ExpiresAt { get; } = expiresAt;

    /// <summary>
    /// Gets the bytes the message counts with against
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>: those of its topic and of its payload.
    /// </summary>
    public long Charge => GetCharge(Topic.Utf8.Length, Payload.Length);

    /// <summary>
    /// Adds up what a message counts with against <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>, in 64 bits:
    /// a topic and a payload whose lengths together pass what an <see cref="int"/> holds give a number above every
    /// limit, never a negative one.
    /// </summary>
    /// <param name="topicBytes">
    /// The length of the topic in UTF-8 bytes.
    /// </param>
    /// <param name="payloadBytes">
    /// The length of the payload.
    /// </param>
    /// <returns>
    /// The sum of the two.
    /// </returns>
    public static long GetCharge(int topicBytes, int payloadBytes) => (long)topicBytes + payloadBytes;

    /// <summary>
    /// Tells whether the message's lifetime has passed at a moment. A message that does not expire is never past
    /// it, whatever the moment.
    /// </summary>
    /// <param name="now">
    /// A timestamp of the router's clock.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message has a lifetime and <paramref name="now"/> is at or past its end.
    /// </returns>
    public bool HasExpiredAt(long now) => now >= ExpiresAt;
}
