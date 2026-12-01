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
/// <param name="storedAt">
/// The timestamp of the router's clock at which the message was stored, from which <paramref name="lifetime"/>
/// counts; not looked at for a message that does not expire.
/// </param>
internal sealed class RetainedMessage(MqttTopic topic, byte[] payload, MqttQoS qos, TimeSpan? lifetime, long storedAt)
{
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
    /// Gets the bytes the message counts with against
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>: those of its topic and of its payload.
    /// </summary>
    public int Charge => Topic.Utf8.Length + Payload.Length;

    /// <summary>
    /// Tells whether the message's lifetime has passed. A message that does not expire costs no look at the clock.
    /// </summary>
    /// <param name="time">
    /// The router's clock.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message has a lifetime and at least that much time has gone by since it was
    /// stored.
    /// </returns>
    public bool HasExpired(TimeProvider time) => Lifetime is { } span && time.GetElapsedTime(storedAt) >= span;
}
